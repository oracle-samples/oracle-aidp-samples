"""Run one ready public sample plan with its wheels and check the local Spark result.

The [worked examples and archive inventories](README.md) identify the script
and pinned packages used by each replay.
"""

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from zipfile import ZipFile

from df2aidp.artifacts import file_hash, prepare_wheels, validate_plan
from prepare import CASES, HERE


def replay(case, prepared, output):
    if (sys.implementation.name, sys.version_info[:2], platform.system(), platform.machine()) != (
            "cpython", (3, 11), "Linux", "x86_64"):
        raise ValueError("Run this local replay on Linux x86-64 with CPython 3.11 for the sample's native wheels.")
    plan_path = prepared / "plan" / "plan.json"
    plan = json.loads(plan_path.read_text())
    target = validate_plan(plan)
    script = HERE / CASES[case]["script"]
    if plan["source"]["id"] != "sample-run-" + case or plan["source"]["script"]["sha256"] != file_hash(script):
        raise ValueError("Plan the selected synthetic run and its published script before replay.")
    if output.exists():
        raise ValueError(f"Choose a fresh Parquet output directory: {output}")
    spark_submit = shutil.which("spark-submit")
    if not spark_submit:
        raise ValueError("Add the Spark 3.5 spark-submit executable to PATH.")
    with tempfile.TemporaryDirectory() as tmp:
        scratch = Path(tmp)
        archive = prepared / "archive.zip"
        wheels, _ = prepare_wheels(plan, archive, target, scratch)
        venv = scratch / "venv"
        subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True)
        python = str(venv / "bin/python")
        env = {**os.environ, "PYSPARK_PYTHON": python, "PYSPARK_DRIVER_PYTHON": python, "PYTHONNOUSERSITE": "1"}
        env.pop("PYTHONPATH", None)
        subprocess.run([python, "-m", "pip", "--isolated", "--disable-pip-version-check", "install", "--no-index",
                        "--no-deps", *(str(w.path) for w in wheels.values())], env=env, check=True)
        command = [spark_submit, "--master", "local[2]", "--conf", "spark.ui.enabled=false",
                   "--conf", "spark.sql.shuffle.partitions=2"]
        for member in target.provided_jars:
            jar = scratch / Path(member).name
            with ZipFile(archive) as source:
                jar.write_bytes(source.read(member))
            command.extend(["--jars", str(jar)])
        command.extend([str(HERE / "local_spark_check.py"), case, str(plan_path.resolve()), str(output.resolve())])
        subprocess.run(command, cwd=scratch, env=env, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("case", choices=CASES)
    parser.add_argument("--prepared", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    replay(args.case, args.prepared, args.output)
