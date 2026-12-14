"""Render immutable AIDP notebooks for an application and its isolated replay."""

import hashlib
import inspect
import json
import shlex
from pathlib import PurePosixPath

from .source import SESSION_TIME_ZONE
from .verify_runtime import notebook_wheel_origin


def requirements(paths, hashes):
    lines = ["--no-index", "--require-hashes"]
    for name, path in sorted(paths.items()):
        lines.append(f"{PurePosixPath(path).as_uri()} --hash=sha256:{hashes[name]}")
    return ("\n".join(lines) + "\n").encode()


def stage_bytes(client, directory, destination, content):
    from .artifacts import Artifact

    name = PurePosixPath(destination).name
    local = directory / name
    local.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    client.ensure_object(destination, Artifact(local, name, digest))
    return digest


def cell(name, code):
    return {"id": name, "cell_type": "code", "metadata": {"type": "python"},
            "execution_count": None, "outputs": [], "source": code.splitlines(keepends=True)}


def encode(book):
    return json.dumps(book, sort_keys=True, separators=(",", ":")).encode()


def arguments_cell(args):
    return cell("arguments", f"_df_arguments = {args!r}")


def render(script_path, script_hash, args, requirements_path=None, hashes=None, *, session_time_zone=None):
    cells = []
    if requirements_path:
        cells.append(cell("libraries", "%pip install -r " + shlex.quote(requirements_path)))
        if not hashes:
            raise ValueError("A notebook requirements file needs a pinned wheel set.")
        cells.append(cell("wheel-origin", inspect.getsource(notebook_wheel_origin) + f"""
from importlib.metadata import distribution
_df_wheels = {dict(sorted(hashes.items()))!r}
_df_roots = {{notebook_wheel_origin(distribution(name), digest)["notebook_root"] for name, digest in _df_wheels.items()}}
if len(_df_roots) != 1:
    raise ValueError("The staged wheels must resolve in one notebook environment")
_df_notebook_root = _df_roots.pop()
"""))
    if session_time_zone is not None:
        cells.append(cell("spark-session", "from pyspark.sql import SparkSession\n"
                          f"SparkSession.builder.getOrCreate().conf.set({SESSION_TIME_ZONE!r}, {session_time_zone!r})\n"))
    cells.append(arguments_cell(args))
    cells.append(cell("application", f"""import hashlib, os, runpy, sys
from pathlib import Path
_df_script = {script_path!r}
if hashlib.sha256(Path(_df_script).read_bytes()).hexdigest() != {script_hash!r}:
    raise ValueError("The staged Python script differs from the applied release")
_df_argv, _df_path = sys.argv, sys.path[:]
try:
    sys.argv = [_df_script, *_df_arguments]
    sys.path.insert(0, os.path.dirname(_df_script))
    try:
        runpy.run_path(_df_script, run_name="__main__")
    except SystemExit as exit_status:
        if exit_status.code not in (None, 0):
            raise
finally:
    sys.argv, sys.path[:] = _df_argv, _df_path
"""))
    return encode({"nbformat": 4, "nbformat_minor": 5, "cells": cells,
                   "metadata": {"kernelspec": {"name": "notebook", "display_name": "Python", "language": "python"},
                                "language_info": {"name": "python", "file_extension": ".py", "mimetype": "text/x-python"}}})


def recipe_digest(session_time_zone=None):
    # Pin the generated bootstrap and wheel-lock format independently of release-specific paths.
    hashes = {"example": "0" * 64}
    template = render("/Workspace/entry.py", "0" * 64, [], "/Workspace/requirements.txt", hashes,
                      session_time_zone=session_time_zone)
    lock = requirements({"example": "/Workspace/example.whl"}, hashes)
    return hashlib.sha256(template + lock).hexdigest()


def replay(applied, args, config, helper_path):
    book = json.loads(applied)
    cells = book["cells"]
    ids = [c.get("id") for c in cells]
    prefix = ["libraries", "wheel-origin"] if "libraries" in ids else []
    if "spark-session" in ids:
        prefix.append("spark-session")
    if ids != [*prefix, "arguments", "application"]:
        raise ValueError("Unexpected cells in the applied notebook.")
    probe = cell("probe", f"""import json, os, runpy
from pyspark.sql import SparkSession
_df_config = json.loads({json.dumps(config, separators=(",", ":"))!r})
_df_helpers = runpy.run_path({helper_path!r})
_df_spark = SparkSession.builder.getOrCreate()
_df_proof = dict(phase="notebook", attempt=_df_config["attempt"], passed=False, workload_completed=False,
                 session=dict(application_id=_df_spark.sparkContext.applicationId, driver_pid=os.getpid()))
for _df_spec in _df_config["packages"].values():
    if "wheel_sha256" in _df_spec:
        _df_spec["notebook_root"] = _df_proof["session"]["library_root"] = _df_notebook_root
_df_proof["probe"] = _df_helpers["phase_result"](_df_spark, "probe", _df_config)
if not _df_proof["probe"]["passed"]:
    print(_df_helpers["evidence_line"](_df_proof), flush=True)
    raise RuntimeError("Notebook library or test sink preflight failed")
""")
    compare = cell("compare", """_df_proof["workload_completed"] = True
_df_compare_spark = SparkSession.builder.getOrCreate()
_df_session = dict(application_id=_df_compare_spark.sparkContext.applicationId, driver_pid=os.getpid())
_df_proof["comparison_session"] = _df_session
if any(_df_proof["session"][key] != value for key, value in _df_session.items()):
    print(_df_helpers["evidence_line"](_df_proof), flush=True)
    raise RuntimeError("The Spark application or notebook driver changed during the workload")
_df_proof["compare"] = _df_helpers["phase_result"](_df_compare_spark, "compare", _df_config)
_df_proof["passed"] = _df_proof["compare"]["passed"]
_df_result = _df_helpers["evidence_line"](_df_proof)
print(_df_result, flush=True)
if not _df_proof["passed"]:
    raise RuntimeError("Notebook replay outputs differ from Data Flow")
oidlUtils.notebook.exit(_df_result)
""")
    book["cells"] = [*cells[:-2], arguments_cell(args), probe, cells[-1], compare]
    return encode(book)
