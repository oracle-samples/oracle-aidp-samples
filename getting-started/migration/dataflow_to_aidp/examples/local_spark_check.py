"""Check imports, the original entry script and expected rows for a local replay.

The [worked examples and archive inventories](README.md) link to each script,
its packaged libraries and its expected rows.
"""

from collections import Counter
from importlib import import_module, metadata
import json
from pathlib import Path
import runpy
import sys
from unittest.mock import patch

from pyspark.sql import SparkSession


HERE = Path(__file__).resolve().parent


def imported_versions(imports):
    for modules in imports.values():
        for module in modules:
            import_module(module)
    return {name: metadata.version(name) for name in imports}


def run(case, plan_file, output):
    spec = json.loads((HERE / "workloads.json").read_text())[case]
    plan = json.loads(Path(plan_file).read_text())
    imports = spec["imports"]
    pinned = {lib["name"].lower(): lib["version"] for lib in plan["libraries"]}
    expected_versions = {name: pinned[name.lower()] for name in imports}
    spark = SparkSession.builder.getOrCreate()
    try:
        spark.sparkContext.setLogLevel("ERROR")
        driver = imported_versions(imports)
        workers = spark.sparkContext.parallelize([0, 1], 2).mapPartitions(lambda _: [imported_versions(imports)]).collect()
        if driver != expected_versions or workers != [expected_versions, expected_versions]:
            raise ValueError(f"Unexpected imports for {case}: driver={driver}, worker partitions={workers}")
        for pin in plan["target"].get("provided_jars", {}).values():
            runtime = runpy.run_path(str(HERE.parent / "df2aidp" / "verify_runtime.py"))
            loaded = runtime["loaded_jar"](spark, pin["class_name"])
            if (loaded["sha256"] != pin["sha256"] or loaded["scala_binary"] != pin["scala_binary"]
                    or loaded["spark_version"].split(".")[:2] != pin["spark_version"].split(".")[:2]):
                raise ValueError(f"Unexpected local GraphFrames JAR or runtime: {loaded}")
        script = str(HERE / spec["script"])
        arguments = [script, "--input", str(HERE / spec["input"]), "--output", output, *spec.get("arguments", [])]
        with patch.object(sys, "argv", arguments):
            runpy.run_path(script, run_name="__main__")
        actual = spark.read.parquet(output)
        expected = spark.read.schema(spec["schema"]).json(str(HERE / spec["expected"]))
        expected_schema = expected.schema
        for name, attributes in spec.get("field_metadata", {}).items():
            expected_schema[name].metadata = attributes
        if actual.schema != expected_schema:
            raise ValueError(f"Expected schema {expected_schema.json()}, got {actual.schema.json()}")
        got, want = Counter(map(tuple, actual.collect())), Counter(map(tuple, expected.collect()))
        if got != want:
            raise ValueError(f"Different rows: missing={want - got}, additional={got - want}")
        print(f"{case} matched {sum(want.values())} Parquet rows and verified driver and local worker imports.")
    finally:
        spark.stop()


if __name__ == "__main__":
    run(*sys.argv[1:])
