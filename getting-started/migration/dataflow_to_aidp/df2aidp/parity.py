"""Bind a verification case to the recorded Data Flow invocation."""

import re
from collections import deque
from urllib.parse import urlsplit

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from .source import SESSION_TIME_ZONE, configured_time_zone, digest_json, launch_arguments, matches_archive, read_resource


IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_]*"
FORMATS = {"table", "parquet", "orc", "delta", "json", "csv"}


def reference_run(options, source):
    key = options.reference_run_id
    if not key and not options.reference_run:
        key = source.get("id") if source["kind"] == "run" else None
        if not key:
            raise ValueError("Supply --reference-run JSON or --reference-run-id OCID.")
    run = read_resource(options, "run", options.reference_run, key)
    if (not isinstance(run.get("id"), str) or not run["id"] or (key and key != run["id"])
            or run.get("lifecyclestate") != "SUCCEEDED"):
        raise ValueError("Verification requires an identified, successful Data Flow reference run.")
    application = source.get("application_id")
    same_source = (run.get("applicationid") == application if application
                   else source["kind"] == "run" and source.get("id") == run["id"])
    if not same_source:
        raise ValueError("The reference run does not belong to the applied Data Flow application.")
    uri, args = launch_arguments(run)
    if (str(run.get("language") or source["language"]).upper() != "PYTHON"
            or str(run.get("type") or "BATCH").upper() != "BATCH"
            or (source.get("file_uri") and source["file_uri"] != uri)
            or not matches_archive(source, run, require_selected=True)):
        raise ValueError("The reference run must use the planned Python entry point and dependency archive.")
    pinned_args = (source.get("launch") or {}).get("arguments_sha256")
    if source["kind"] == "run" and source.get("id") == run["id"] and pinned_args and digest_json(args) != pinned_args:
        raise ValueError("The reference export's arguments differ from the plan for the same Data Flow run.")
    if (source["kind"] == "run" and source.get("id") == run["id"] and "spark_configuration" in source
            and configured_time_zone(run) != source["spark_configuration"].get(SESSION_TIME_ZONE)):
        raise ValueError(f"The reference export's {SESSION_TIME_ZONE} differs from the plan for the same run.")
    return run, args


def oci_path(value, *, root=False):
    if not isinstance(value, str) or not re.fullmatch(r"oci://[A-Za-z0-9_.-]+@[A-Za-z0-9_-]+(?:/[A-Za-z0-9._=+/ -]*)?", value):
        raise ValueError("Use an explicit oci://bucket@namespace/path without patterns or escapes.")
    uri = urlsplit(value)
    parts = uri.path.removesuffix("/").split("/")[1:]
    if (not parts and not root) or any(part in ("", ".", "..") for part in parts):
        raise ValueError("Object Storage paths must identify a concrete prefix.")
    return value.rstrip("/")


def table_name(value, parts):
    if not isinstance(value, str) or not re.fullmatch(IDENTIFIER + (r"\." + IDENTIFIER) * (parts - 1), value):
        raise ValueError("Use catalog.schema for a test schema and catalog.schema.table for a table.")
    return value


def overlap(left, right):
    left, right = left.lower().rstrip("/") + "/", right.lower().rstrip("/") + "/"
    return left.startswith(right) or right.startswith(left)


def bind_argument(args, replay, bound, index, original, target):
    if type(index) is not int or not 0 <= index < len(args) or index in bound:
        raise ValueError("Invalid or reused argument_index in the verification case.")
    token = args[index]
    if token == original:
        replay[index] = target
    elif token.startswith("--") and token.partition("=")[2] == original:
        replay[index] = token.partition("=")[0] + "=" + target
    else:
        raise ValueError(f"The reference run's argument at index {index} differs from the case.")
    bound.add(index)


def output_bindings(case, args, attempt):
    if not isinstance(case, dict) or set(case) - {"outputs", "inputs", "test_root", "test_schema", "imports", "run_as",
                                                  "check_session_time_zone"}:
        raise ValueError("Expected a verification case with outputs, test_root or test_schema, and optional imports.")
    if "check_session_time_zone" in case and type(case["check_session_time_zone"]) is not bool:
        raise ValueError("check_session_time_zone must be a boolean.")
    if "run_as" in case and (not isinstance(case["run_as"], str) or not case["run_as"].strip()):
        raise ValueError("run_as must identify the AIDP verification principal.")
    outputs = case.get("outputs")
    if not isinstance(outputs, list) or not outputs:
        raise ValueError("Declare the application's writable outputs and their argument bindings in the case.")
    root = oci_path(case["test_root"], root=True) if "test_root" in case else None
    schema = table_name(case["test_schema"], 2) if "test_schema" in case else None
    arguments = list(args)
    bound, names, protected, result = set(), set(), [], []
    for item in outputs:
        if not isinstance(item, dict) or set(item) - {"name", "format", "argument_index", "reference", "snapshot", "partition_by", "header"}:
            raise ValueError("Unknown field in verification output.")
        name, fmt = item.get("name"), item.get("format")
        if not isinstance(name, str) or not re.fullmatch(IDENTIFIER, name) or name.lower() in names:
            raise ValueError("Give each output a unique identifier as its name.")
        names.add(name.lower())
        if not isinstance(fmt, str) or fmt not in FORMATS:
            raise ValueError(f"Unsupported Spark format for output {name}.")
        if "header" in item and (fmt != "csv" or not isinstance(item["header"], bool)):
            raise ValueError(f"Output {name} accepts a boolean header option only for CSV.")
        index = item.get("argument_index")
        original = item.get("reference")
        baseline = item.get("snapshot", original)
        if fmt == "table":
            table_name(original, 3)
            table_name(baseline, 3)
            if not schema or any(p.rsplit(".", 1)[0].lower() == schema.lower() for p in (original, baseline)):
                raise ValueError("Choose a separate test_schema for table outputs.")
            sink = f"{schema}.df2aidp_{attempt}_{name}"
        else:
            oci_path(original)
            oci_path(baseline)
            if not root:
                raise ValueError("Set test_root for Object Storage outputs.")
            sink = f"{root}/{attempt}/{name}"
        for other in result:
            if ((fmt == "table" and other["format"] == "table" and original.lower() == other["source"].lower())
                    or (fmt != "table" and other["format"] != "table" and overlap(original, other["source"]))):
                raise ValueError(f"Output {name} shares a write location with {other['name']}.")
        bind_argument(args, arguments, bound, index, original, sink)
        columns = item.get("partition_by", [])
        if (not isinstance(columns, list) or any(not isinstance(c, str) or not re.fullmatch(IDENTIFIER, c) for c in columns)
                or len(set(columns)) != len(columns)):
            raise ValueError(f"Invalid partition_by columns for {name}.")
        protected.extend((original, baseline))
        result.append({"name": name, "format": fmt, "source": original, "reference": baseline,
                       "test": sink, "partition_by": columns, **({"header": item.get("header", False)} if fmt == "csv" else {})})
    # A sink may also be embedded in a second option or JSON argument. Respect path/name
    # boundaries so an input such as orders_history is independent of the orders output.
    sink_patterns = [re.compile(r"(?<![\w.])" + re.escape(src.rstrip("/")) + r"""(?=$|[/\s'",;)\]}?#])""",
                                0 if src.startswith("oci://") else re.IGNORECASE) for src in protected]
    inputs = case.get("inputs", [])
    if not isinstance(inputs, list):
        raise ValueError("inputs must be a list of reference argument and snapshot bindings.")
    for item in inputs:
        if not isinstance(item, dict) or set(item) != {"argument_index", "reference", "snapshot"}:
            raise ValueError("Each input needs argument_index, reference and snapshot.")
        original, snapshot = item["reference"], item["snapshot"]
        if isinstance(original, str) and original.startswith("oci://"):
            oci_path(original)
            oci_path(snapshot)
        else:
            table_name(original, 3)
            table_name(snapshot, 3)
        bind_argument(args, arguments, bound, item["argument_index"], original, snapshot)
        protected.extend((original, snapshot))
    for i, arg in enumerate(args):
        if i not in bound:
            if any(pattern.search(arg) for pattern in sink_patterns):
                raise ValueError("A reference sink also occurs in an unbound argument. Review the write bindings.")
            protected.append(arg.partition("=")[2] if arg.startswith("--") and "=" in arg else arg)
    for value in protected:
        if root and value.startswith("oci://") and overlap(root, value):
            raise ValueError("The test root overlaps a reference or input location.")
        if schema and value.lower().startswith(schema.lower() + "."):
            raise ValueError("The test schema overlaps a source or reference table.")
    return arguments, result


def import_contract(plan, case):
    libs = {canonicalize_name(lib["name"]): lib for lib in plan["libraries"]}
    provided = plan["target"]["provided_packages"]
    versions = {name: lib["version"] for name, lib in libs.items()}
    environment = plan["target"]["marker_environment"]
    queue = deque((name, "") for name in libs)
    seen = set()
    while queue:
        name, extra = queue.popleft()
        if (name, extra) in seen:
            continue
        seen.add((name, extra))
        for raw in libs[name].get("requires_dist", []):
            req = Requirement(raw)
            if req.marker and not req.marker.evaluate(environment={**environment, "extra": extra}):
                continue
            dep = canonicalize_name(req.name)
            if dep in provided and dep not in libs:
                versions[dep] = provided[dep]
            if dep in libs:
                queue.extend((dep, canonicalize_name(e)) for e in req.extras)
    probes = {name: {"version": version, "modules": [],
                     "runtime": name not in libs or libs[name].get("provider") == "target_runtime"}
              for name, version in sorted(versions.items())}
    for name, lib in libs.items():
        if lib.get("provider") != "target_runtime":
            probes[name]["wheel_tags"] = lib["tags"]
    for name, extra in sorted(seen):
        if extra:
            probes[name].setdefault("extras", []).append(extra)
    overrides = case.get("imports", {})
    if not isinstance(overrides, dict):
        raise ValueError("imports must map distribution names to Python modules.")
    for name, modules in overrides.items():
        key = canonicalize_name(name) if isinstance(name, str) else None
        if key not in probes and key not in provided:
            raise ValueError(f"Import override {name!r} is outside the applied package set.")
        if (not isinstance(modules, list) or not modules or any(
                not isinstance(m, str) or not re.fullmatch(IDENTIFIER + r"(?:\." + IDENTIFIER + ")*", m) for m in modules)):
            raise ValueError(f"Supply a list of dotted Python import names for {name}.")
        if key not in probes:
            probes[key] = {"version": provided[key], "runtime": True}
        probes[key]["modules"] = modules
    return probes
