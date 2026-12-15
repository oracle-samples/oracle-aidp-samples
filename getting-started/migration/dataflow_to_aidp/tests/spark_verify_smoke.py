"""Check driver and executor imports and Parquet comparisons with local test data.

Run this script with spark-submit on two disposable executors. It calls
df2aidp/verify_runtime.py on the driver, probes the packaging library installed
on each node, and creates its own sample rows in temporary directories.
This example uses the Spark environment directly and requires no archive.zip.
"""

import base64
import importlib.metadata
import io
import json
import runpy
import sys
import tempfile
import zlib
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from packaging.markers import default_environment
from pyspark.sql import SparkSession


RUNTIME = Path(__file__).resolve().parents[1] / "df2aidp" / "verify_runtime.py"


def run_phase(phase, config):
    encoded = base64.urlsafe_b64encode(json.dumps(config).encode()).decode()
    stdout = io.StringIO()
    failed = False
    with redirect_stdout(stdout), patch.object(sys, "argv", [str(RUNTIME), phase, encoded]):
        try:
            runpy.run_path(str(RUNTIME), run_name="__main__")
        except RuntimeError:
            failed = True
    prefix = "DF2AIDP_VERIFY_V1="
    line, = (line for line in stdout.getvalue().splitlines() if line.startswith(prefix))
    proof = json.loads(zlib.decompress(base64.urlsafe_b64decode(line[len(prefix):])))
    assert proof["attempt"] == config["attempt"] and proof["phase"] == phase
    assert failed == (phase == "probe" and not proof["passed"])
    return proof


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        packages = {"packaging": {"version": importlib.metadata.version("packaging"),
                                  "modules": ["packaging.version"], "runtime": False, "wheel_tags": ["py3-none-any"]}}
        with tempfile.TemporaryDirectory() as tmp:
            output = {"name": "orders", "format": "parquet", "partition_by": ["day"],
                      "reference": str(Path(tmp) / "reference"), "test": str(Path(tmp) / "test")}
            schema = "day int, value string, attributes map<string,int>"
            first, second = (1, "a", {"x": 1, "y": 2}), (1, "b", None)
            spark.createDataFrame([first, second, first], schema).write.parquet(output["reference"])
            config = {"attempt": "local-smoke", "packages": packages, "outputs": [output],
                      "environment": {"python_version": default_environment()["python_version"]},
                      "inputs": [{"argument_index": 1, "snapshot": output["reference"]}]}
            imports = run_phase("probe", config)
            assert imports["passed"] and len(imports["executors"]) >= 2, imports
            assert imports["sinks"] == {"orders": "ready"} and imports["inputs"] == {"1": True}
            for node in [imports["driver"], *imports["executors"].values()]:
                assert node["packages"]["packaging"]["compatible_tag"] == "py3-none-any"
            incompatible = run_phase("probe", {**config, "environment": {"platform_machine": "other-cpu"}})
            assert not incompatible["passed"] and all(n["environment_mismatches"] for n in incompatible["executors"].values())
            spark.createDataFrame([second, first, first], schema).write.parquet(output["test"])
            assert run_phase("compare", config)["passed"]
            rejected = run_phase("probe", config)
            assert not rejected["passed"] and rejected["sinks"] == {"orders": "test sink already exists"}
            spark.createDataFrame([second, first, second], schema).write.mode("overwrite").parquet(output["test"])
            mismatch = run_phase("compare", config)["outputs"]["orders"]
            assert not mismatch["passed"] and mismatch["reference_only"] == mismatch["test_only"] == 1, mismatch
        print("Verified imports on driver and executors " + ", ".join(imports["executors"]) + " and exact Parquet parity.")
    finally:
        spark.stop()
