"""Verify an applied release using an isolated copy of its Python task."""

import base64
import hashlib
import json
import re
import tempfile
import time
import uuid
import zlib
from contextlib import closing
from pathlib import Path, PurePosixPath

import yaml
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import Version

from . import aidp, notebook
from .apply import (active_cluster, check_provided_jars, cluster_lock, destination_for, job_spec, library_states,
                    read_job, release_from_arguments_hash, save, verify_job, wait)
from .artifacts import Artifact, entry_name, file_hash, validate_plan
from .parity import import_contract, output_bindings, reference_run
from .source import SESSION_TIME_ZONE, configured_time_zone, digest_json
from .spark_conf import REFERENCE_LOG, compare_workload_zone, python_stdout, reference_zone


TERMINAL = {"SUCCESS", "FAILED", "INTERNAL_ERROR", "CANCELED", "TIMED_OUT", "SKIPPED",
            "UPSTREAM_FAILED", "UPSTREAM_CANCELED", "EXCLUDED"}
ACTIVE = {"PENDING", "QUEUED", "RUNNING", "BLOCKED", "CANCELING", "PAUSED_MAINTENANCE"}
PHASES = ("probe", "main", "compare")
TRANSIENT = {429, 500, 502, 503, 504}


class TaskPending(Exception):
    """Terminal run metadata is visible before the corresponding task or output."""


def verified_import_paths(check, spec, location):
    imports = check.get("import_paths") or {}
    if set(imports) != set(check["modules"]):
        return False
    for module, paths in imports.items():
        if not isinstance(paths, list) or not paths or not all(isinstance(p, str) for p in paths):
            return False
        if any(location in PurePosixPath(p).parents for p in paths):
            continue
        match = (check.get("runtime_file_matches") or {}).get(module) or {}
        digest = match.get("runtime_sha256")
        if (not spec.get("runtime") or match.get("runtime_path") not in paths
                or location not in PurePosixPath(match.get("wheel_path") or ".").parents
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or digest != match.get("wheel_sha256")):
            return False
    return True


def applied_job(client, plan, destination, receipt, deadline):
    key, release = receipt["job_key"], receipt["release_id"]
    job = client.get_job(key)
    tasks = job.get("tasks") or []
    root = destination["workspace_folder"]
    folder = root + "/df2aidp_" + release[:24]
    book = folder + "/application.ipynb" if plan.get("library_scope") == "notebook" else None
    template = None
    if len(tasks) != 1:
        raise ValueError("The applied job must have one application task.")
    if book:
        if receipt.get("library_scope") != "notebook":
            raise ValueError("The apply journal belongs to a different library scope.")
        template = client.read_notebook(book, receipt.get("notebook_sha256"))
        path = folder + "/" + entry_name(receipt.get("script_name"))
        args = []
        arguments_hash = plan["source"]["launch"]["arguments_sha256"]
    else:
        path = tasks[0].get("filePath")
        if not isinstance(path, str):
            raise ValueError("The applied Python task is missing.")
        argv = json.loads(tasks[0].get("commandLineArguments") or "null")
        if not isinstance(argv, list) or not argv or any(not isinstance(a, str) for a in argv):
            raise ValueError("The applied Python task has invalid arguments.")
        args = argv[1:]
        arguments_hash = digest_json(args)
    if "{{" in path:
        raise ValueError("Verification requires a literal path for the applied script.")
    script = Artifact(Path(path), entry_name(PurePosixPath(path).name), receipt["script_sha256"])
    hashes = receipt["wheels"]
    libs = {canonicalize_name(lib["name"]): lib for lib in plan["libraries"]
            if lib.get("provider") != "target_runtime" or lib.get("notebook_installer_action")}
    if (hashes.keys() != libs.keys() or any(lib.get("sha256", hashes[name]) != hashes[name] for name, lib in libs.items())
            or release != release_from_arguments_hash(destination, plan, script, arguments_hash, hashes)):
        raise ValueError("Apply journal, workflow arguments and ready plan describe different releases.")
    spec = job_spec(destination, folder, script, args, release, notebook_path=book)
    verify_job(job, spec, key)
    if client.object_info(path) != ("FILE", script.sha256):
        raise ValueError("The applied Python script has changed.")
    active_cluster(client, destination, deadline)
    check_provided_jars(client, plan["target"], destination)
    paths = {name: f"{root}/wheel_{hashes[name]}/{lib['wheel']}" for name, lib in libs.items()}
    if book:
        if any(client.object_info(path) != ("FILE", hashes[name]) for name, path in paths.items()):
            raise ValueError("A staged notebook wheel differs from the applied release.")
        if paths and client.object_info(folder + "/requirements.txt") != (
                "FILE", hashlib.sha256(notebook.requirements(paths, hashes)).hexdigest()):
            raise ValueError("The staged notebook requirements differ from the applied release.")
    else:
        states = library_states(client, paths, plan["target"]["provided_packages"])
        if any(states.get(name) != "INSTALLED" for name in paths):
            raise ValueError("The applied library set is no longer installed on the cluster.")
    if job.get("runAs"):
        spec["runAs"] = job["runAs"]
    return spec, template


def verification_job(applied, args, config, helper_path):
    attempt = config["attempt"]
    encoded = base64.urlsafe_b64encode(json.dumps(config, separators=(",", ":")).encode()).decode()
    template = applied["tasks"][0]
    tasks = []
    if template["type"] == "NOTEBOOK_TASK":
        tasks.append({**template, "notebookPath": helper_path.rsplit("/", 1)[0] + "/verify.ipynb"})
    else:
        for idx, phase in enumerate(PHASES):
            path = template["filePath"] if phase == "main" else helper_path
            argv = args if phase == "main" else [phase, encoded]
            task = {**template, "taskKey": phase, "filePath": path, "commandLineArguments": json.dumps([path, *argv])}
            if idx:
                task["dependsOn"] = [{"taskKey": PHASES[idx - 1]}]
            tasks.append(task)
    spec = {**applied, "name": "df2aidp_verify_" + attempt, "path": helper_path.rsplit("/", 1)[0],
            "description": "df2aidp verification " + attempt, "tasks": tasks}
    if config.get("run_as"):
        spec["runAs"] = config["run_as"]
    return spec


def attach_run(client, state):
    key = state["job_key"]
    rows = client.items("/jobRuns", jobKey=key)
    if len(rows) > 1 or (rows and (not rows[0].get("key") or rows[0].get("jobKey") != key)):
        raise ValueError("The verification job has ambiguous run history.")
    if rows:
        return rows[0]["key"]
    if time.time() - state["submit_intent"] > 23 * 3600:
        raise ValueError("Run submission is unconfirmed and its retry window expired. Use a fresh --attempt.")
    return None


def launch(client, plan, destination, receipt, state, report, args, config, helper, deadline):
    applied, template = applied_job(client, plan, destination, receipt, deadline)
    folder = applied["path"] + "/verify_" + state["attempt_id"]
    helper_path = folder + "/" + helper.name
    if len(helper_path) > 1024:
        raise ValueError("Verification workspace path exceeds the AIDP limit.")
    client.ensure_object(folder)
    client.ensure_object(helper_path, helper)
    spec = verification_job(applied, args, config, helper_path)
    if template is not None:
        content = notebook.replay(template, args, config, helper_path, helper.sha256)
        with tempfile.TemporaryDirectory(prefix="df2aidp-notebook-") as directory:
            notebook.stage_bytes(client, Path(directory), spec["tasks"][0]["notebookPath"], content)
    state["run_as"] = spec.get("runAs")
    key = state.get("job_key") or client.find_job(spec["name"])
    if not key:
        key = client.create_job(spec, digest_json(["verify-job", state["attempt_id"]]))
    state["job_key"] = key
    save(report, state)
    read_job(client, key, spec, deadline, creating=True)
    if "submit_intent" not in state:
        if client.items("/jobRuns", jobKey=key):
            raise ValueError("The verification job already has a run outside this attempt.")
        state["submit_intent"] = time.time()
        save(report, state)
    return client.create_run(key, digest_json(["verify-run", state["attempt_id"]]))


def evidence(output, phase, attempt):
    records = set()
    if not isinstance(output, dict) or not isinstance(output.get("data"), list):
        raise ValueError(f"Invalid AIDP output for {phase}.")
    for item in output.get("data") or []:
        value = item.get("value") if isinstance(item, dict) else None
        if not isinstance(value, str) or item.get("compression"):
            continue
        if item.get("isBase64"):
            value = base64.b64decode(value, validate=True).decode("utf-8")
        records.update(re.findall(r"DF2AIDP_VERIFY_V1=([A-Za-z0-9_-]+={0,2})", value))
    if len(records) != 1:
        raise ValueError(f"Missing or ambiguous {phase} evidence in AIDP task output.")
    compressed = base64.b64decode(records.pop(), altchars=b"-_", validate=True)
    inflater = zlib.decompressobj()
    try:
        payload = inflater.decompress(compressed, 16 * 1024**2)
    except zlib.error as exc:
        raise ValueError(f"Invalid {phase} evidence.") from exc
    if not inflater.eof or inflater.unused_data:
        raise ValueError(f"Truncated or oversized {phase} evidence.")
    result = json.loads(payload)
    if (not isinstance(result, dict) or result.get("attempt") != attempt or result.get("phase") != phase
            or type(result.get("passed")) is not bool):
        raise ValueError(f"The {phase} evidence does not identify this attempt.")
    return result


def validate_evidence(result, config, notebook_root=None):
    if not result["passed"]:
        return
    names = {out["name"] for out in config["outputs"]}
    if result["phase"] == "probe":
        for member, pin in config.get("provided_jars", {}).items():
            expected = {k: pin[k] for k in ("spark_version", "scala_binary", "class_name", "sha256")}
            if result.get("jvm_libraries", {}).get(member) != expected:
                raise ValueError(f"Missing or different JVM class origin for {member}.")
        if config.get("check_session_time_zone") and not result.get("session_time_zone"):
            raise ValueError("The Spark preflight session did not report its time zone.")
        nodes = result.get("executors") or {}
        expected = result.get("expected_executors") or []
        if (not expected or "driver" in nodes or not set(expected).issubset(nodes)
                or result.get("missing_executors") != [] or result.get("sinks") != dict.fromkeys(names, "ready")
                or result.get("inputs", {}) != {str(i["argument_index"]): True for i in config["inputs"]}):
            raise ValueError("Import or sink evidence is incomplete.")
        for node in [result.get("driver") or {}, *nodes.values()]:
            checks = node.get("packages") or {}
            if node.get("passed") is not True or checks.keys() != config["packages"].keys():
                raise ValueError("A node has incomplete import evidence.")
            observed = node.get("environment") or {}
            if (not observed.get("python_full_version") or node.get("environment_mismatches") != {}
                    or any(observed.get(k) != v for k, v in config["environment"].items())):
                raise ValueError("A node has incomplete or incompatible Python environment evidence.")
            for name, check in checks.items():
                spec = config["packages"][name]
                if (check.get("passed") is not True or not check.get("modules") or not check.get("version")
                        or Version(check["version"]) != Version(spec["version"])
                        or not set(spec["modules"]).issubset(check["modules"])):
                    raise ValueError(f"Incomplete import evidence for {name}.")
                if check.get("metadata_available") is True:
                    if "requires_python" not in check or not isinstance(check.get("dependencies"), dict):
                        raise ValueError(f"Missing installed metadata checks for {name}.")
                    if check["requires_python"] and not SpecifierSet(check["requires_python"]).contains(
                            observed["python_full_version"], prereleases=True):
                        raise ValueError(f"The observed Python version does not satisfy {name}.")
                elif check.get("metadata_available") is not False or not spec["runtime"]:
                    raise ValueError(f"Missing installed metadata for {name}.")
                if "wheel_tags" in spec and check.get("compatible_tag") not in spec["wheel_tags"]:
                    raise ValueError(f"Missing compatible wheel tag for {name}.")
                if spec.get("wheel_sha256"):
                    location = PurePosixPath(check.get("distribution_path") or ".")
                    if (not notebook_root or check.get("notebook_root") != notebook_root
                            or PurePosixPath(notebook_root) not in location.parents
                            or check.get("installed_wheel_sha256") != spec["wheel_sha256"]
                            or not verified_import_paths(check, spec, location)):
                        raise ValueError(f"Missing notebook installation evidence for {name}.")
    else:
        outputs = result.get("outputs") or {}
        if outputs.keys() != names:
            raise ValueError("Missing output comparison evidence.")
        for out in config["outputs"]:
            row = outputs[out["name"]]
            if (row.get("passed") is not True or row.get("schema_matches") is not True
                    or type(row.get("reference_rows")) is not int or row["reference_rows"] < 0
                    or row["reference_rows"] != row.get("test_rows")
                    or row.get("reference_only") != 0 or row.get("test_only") != 0
                    or (out["partition_by"] and row.get("partition_count_differences") != 0)):
                raise ValueError("Output evidence does not establish parity.")


def notebook_cells(output):
    if (not isinstance(output, dict) or output.get("isTruncated") or output.get("taskType") != "NOTEBOOK_TASK"
            or not isinstance(output.get("data"), list)):
        raise ValueError("Missing or truncated executed notebook.")
    books = [item for item in output["data"] if isinstance(item, dict) and item.get("type") == "NOTEBOOK"]
    if len(books) != 1 or books[0].get("compression"):
        raise ValueError("Expected exactly one executed notebook from the task.")
    value = books[0].get("value")
    if not isinstance(value, str):
        raise ValueError("Missing executed notebook content.")
    if books[0].get("isBase64"):
        value = base64.b64decode(value, validate=True)
    book = json.loads(value)
    if not isinstance(book, dict) or not isinstance(book.get("cells"), list):
        raise ValueError("Missing executed notebook cells.")
    cells = {}
    for cell in book["cells"]:
        name = cell.get("id") if isinstance(cell, dict) else None
        if not isinstance(name, str) or not name or name in cells or not isinstance(cell.get("outputs"), list):
            raise ValueError("Ambiguous or missing notebook cell output.")
        cells[name] = cell
    return cells


def notebook_outputs(output):
    outputs = {}
    for name, cell in notebook_cells(output).items():
        text = []
        for row in cell["outputs"]:
            if not isinstance(row, dict):
                raise ValueError("Invalid executed notebook cell output.")
            if row.get("output_type") == "error":
                text.append("ERROR: " + str(row.get("evalue", "")))
            else:
                fragment = row.get("text") if row.get("output_type") == "stream" else (row.get("data") or {}).get("text/plain")
                if isinstance(fragment, str) or (isinstance(fragment, list) and all(isinstance(part, str) for part in fragment)):
                    text.append("".join(fragment))
        outputs[name] = "\n".join(text)
    return outputs


def notebook_installer(cells, wheels):
    if not wheels and "libraries" not in cells:
        return {"status": "runtime_only", "wheels": {}}
    log = cells.get("libraries", "")
    if not wheels or not log:
        raise ValueError("Missing or unexpected notebook installer output.")
    if re.search(r"(?im)^(?:ERROR\b|Invalid pip command\b|Traceback\b)", log):
        return {"status": "failed", "wheels": wheels}
    if not re.search(r"(?m)^(?:Successfully installed\s+|Requirement already satisfied:)", log):
        raise ValueError("The notebook installer did not confirm installation.")
    return {"status": "installed", "wheels": wheels}


def collect_notebook(client, state, mapping, config):
    overall = state["run_status"]
    key = mapping.get("main")
    if not key:
        if overall == "SUCCESS":
            raise TaskPending("notebook task key")
        state.update(status="failed", reason=f"AIDP notebook run ended in {overall}.")
        return
    task = client.get_task_run(key)
    if (set(mapping) != {"main"} or task.get("key") != key or task.get("taskKey") != "main"
            or task.get("jobRunKey") != state["run_key"] or task.get("jobKey") != state["job_key"]):
        raise ValueError("Notebook evidence belongs to another task or run.")
    status = (task.get("state") or {}).get("status")
    state["notebook_task"] = {"key": key, "status": status}
    if overall == "SUCCESS" and status in ACTIVE:
        raise TaskPending("notebook task completion")
    completed = overall == status == "SUCCESS"
    if not completed:
        state.update(status="failed", reason=f"AIDP notebook run ended in {overall}, task {status}.")
    try:
        output = client.fetch_output(key, task.get("outputKey"))
    except aidp.ServiceError as exc:
        if completed and exc.status in TRANSIENT | {404, 409}:
            raise TaskPending("notebook task output") from exc
        if completed:
            raise
        state["notebook_task"]["evidence_error"] = str(exc)
        return
    if completed and not task.get("outputKey") and not output.get("data"):
        raise TaskPending("notebook task output")
    try:
        cells = notebook_outputs(output)
        zone = state["spark_configuration"][SESSION_TIME_ZONE]
        if zone["status"] != "not_requested":
            compare_workload_zone(zone, cells.get("application", ""))
        wheels = {name: spec["wheel_sha256"] for name, spec in config["packages"].items() if "wheel_sha256" in spec}
        install = state["notebook_installation"] = notebook_installer(cells, wheels)
        if install["status"] == "failed":
            state.update(status="failed", reason="The notebook-scoped pip command failed.")
            return
        # Only an executed verification cell can publish evidence. User code and source strings are not receipts.
        phase_outputs = [{"value": cells[name]} for name in ("probe", "compare") if name in cells]
        proof = evidence({"data": phase_outputs}, "notebook", state["attempt_id"])
    except ValueError as exc:
        if completed:
            raise
        state["notebook_task"]["evidence_error"] = str(exc)
        return
    session = proof.get("session") or {}
    library_root = session.get("library_root")
    if (not session.get("application_id") or not isinstance(session.get("driver_pid"), int)
            or (wheels and (not isinstance(library_root, str)
                            or PurePosixPath(library_root).parent != PurePosixPath("/aidp/libraries/notebook-libraries")))):
        raise ValueError("Notebook evidence is missing its Spark application or driver process.")
    if proof.get("compare") is not None:
        expected_session = {key: session[key] for key in ("application_id", "driver_pid")}
        if proof.get("comparison_session") != expected_session:
            raise ValueError("The output comparison belongs to a different notebook session.")
        state["comparison_session"] = expected_session
    state["notebook_session"] = session
    tasks = state["tasks"] = {}
    for phase in ("probe", "compare"):
        item = proof.get(phase)
        gate_failed = phase == "compare" and tasks.get("probe", {}).get("status") == "FAILED"
        if item is None and (not completed or (gate_failed and proof["passed"] is False)):
            continue
        if (not isinstance(item, dict) or item.get("phase") != phase or item.get("attempt") != state["attempt_id"]
                or type(item.get("passed")) is not bool):
            raise ValueError(f"Missing {phase} evidence from the notebook session.")
        validate_evidence(item, config, session.get("library_root"))
        tasks[phase] = {"key": key, "status": "SUCCESS" if item["passed"] else "FAILED", "evidence": item}
    main_done = proof.get("workload_completed") is True
    tasks["main"] = {"key": key, "status": "SUCCESS" if main_done else "INCOMPLETE"}
    if completed:
        if not proof["passed"] and any(item["status"] == "FAILED" for item in tasks.values()):
            state.update(status="failed", reason="The notebook import, sink, or output checks failed.")
        elif not (proof["passed"] and main_done and all(item["status"] == "SUCCESS" for item in tasks.values())):
            raise ValueError("The completed notebook did not establish compatibility and output parity.")
        else:
            state["status"] = "passed"


def collect_results(client, state, run, config):
    overall = state["run_status"]
    mapping = run.get("taskToTaskRunMap") or {}
    if state.get("library_scope") == "notebook":
        try:
            collect_notebook(client, state, mapping, config)
        except (TypeError, KeyError, AttributeError) as exc:
            raise ValueError("AIDP returned malformed notebook task evidence.") from exc
        return
    tasks = state["tasks"] = {}
    for phase in PHASES:
        if not mapping.get(phase):
            if overall == "SUCCESS":
                raise TaskPending("task keys")
            continue
        key = mapping[phase]
        task = client.get_task_run(key)
        if (task.get("key") != key or task.get("taskKey") != phase or task.get("jobRunKey") != state["run_key"]
                or task.get("jobKey") != state["job_key"]):
            raise ValueError("Task evidence belongs to another run.")
        item = tasks[phase] = {"key": key, "status": (task.get("state") or {}).get("status")}
        if overall == "SUCCESS" and item["status"] in ACTIVE:
            raise TaskPending("terminal task states")
        zone = state["spark_configuration"][SESSION_TIME_ZONE]
        if phase == "main" and zone["status"] != "not_requested" and item["status"] == "SUCCESS":
            output = client.fetch_output(key, task.get("outputKey"))
            if not task.get("outputKey") and not output.get("data") and not output.get("isTruncated"):
                raise TaskPending("Python workload output")
            try:
                compare_workload_zone(zone, python_stdout(output))
            except ValueError as exc:
                zone.update(status="unavailable", reason=str(exc))
        if phase != "main" and item["status"] in {"SUCCESS", "FAILED"}:
            try:
                output = client.fetch_output(key, task.get("outputKey"))
                if overall == "SUCCESS" and not task.get("outputKey") and not output.get("data") and not output.get("isTruncated"):
                    raise TaskPending("task output key for " + phase)
                result = evidence(output, phase, state["attempt_id"])
                validate_evidence(result, config)
                item["evidence"] = result
            except aidp.ServiceError as exc:
                if overall == "SUCCESS" and exc.status in TRANSIENT | {404, 409}:
                    raise TaskPending("task output") from exc
                item["evidence_error"] = str(exc)
            except (ValueError, TypeError, KeyError, AttributeError) as exc:
                item["evidence_error"] = str(exc)
    if overall != "SUCCESS":
        state.update(status="failed", reason=f"AIDP verification run ended in {overall}.")
    elif any(tasks.get(p, {}).get("status") != "SUCCESS" for p in PHASES):
        raise ValueError("A successful job run has incomplete task status evidence.")
    elif any("evidence" not in tasks[p] for p in ("probe", "compare")):
        raise ValueError("AIDP completed the tasks with incomplete verification evidence.")
    elif not all(tasks[p]["evidence"]["passed"] for p in ("probe", "compare")):
        state.update(status="failed", reason="The environment, library, sink, or output checks failed.")
    else:
        state["status"] = "passed"


def monitor(client, state, report, config, deadline):
    while True:
        try:
            run = client.get_run(state["run_key"])
        except aidp.ServiceError as exc:
            if exc.status not in TRANSIENT and (exc.status != 404 or state.get("run_status")):
                raise
            wait(deadline, "AIDP verification run " + state["run_key"])
            continue
        if run.get("key") != state["run_key"] or run.get("jobKey") != state["job_key"]:
            raise ValueError("AIDP returned a different verification run.")
        status = (run.get("state") or {}).get("status")
        if state.get("run_status") != status:
            state.update(run_status=status, status="running")
            save(report, state)
        if status in TERMINAL:
            state.update(start_time=run.get("startTime"), end_time=run.get("endTime"))
            try:
                collect_results(client, state, run, config)
                zone = state["spark_configuration"][SESSION_TIME_ZONE]
                probe_zone = state.get("tasks", {}).get("probe", {}).get("evidence", {}).get("session_time_zone")
                if probe_zone is not None:
                    zone["aidp_preflight"] = probe_zone
                if zone["status"] == "mismatch":
                    state.update(status="failed", reason=f"The workload sessions used different values of {SESSION_TIME_ZONE}.")
                elif state["status"] == "passed" and zone["status"] not in {"match", "not_requested"}:
                    state.update(status="inconclusive", reason=zone.get("reason", "Missing AIDP session time zone evidence."))
                return
            except TaskPending as exc:
                wait(deadline, str(exc))
            except aidp.ServiceError as exc:
                if exc.status not in TRANSIENT | {404}:
                    raise
                wait(deadline, "AIDP task metadata")
            continue
        if status not in ACTIVE:
            raise ValueError(f"Unknown AIDP run state {status!r}.")
        wait(deadline, "AIDP verification run " + state["run_key"])


def verify_plan(options):
    plan = json.loads(options.plan.read_text(encoding="utf-8"))
    validate_plan(plan)
    if plan.get("library_scope") == "notebook":
        zone = plan["source"].get("spark_configuration", {}).get(SESSION_TIME_ZONE)
        if plan.get("notebook_recipe_sha256") != notebook.recipe_digest(zone):
            raise ValueError("The notebook bootstrap changed. Regenerate the plan and apply it before verification.")
    destination = destination_for(plan, options)
    directory = options.state_dir or options.plan.parent / ".df2aidp"
    receipt_path = directory / (digest_json([plan, destination]) + ".json")
    if not receipt_path.is_file():
        raise ValueError("Apply this plan first or supply its original --state-dir and target.")
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if (not isinstance(receipt, dict) or not receipt.get("job_key") or receipt.get("job_intent")
            or receipt.get("archive_sha256") != plan["archive"]["sha256"] or not isinstance(receipt.get("wheels"), dict)
            or any(not re.fullmatch(r"[0-9a-f]{64}", str(receipt.get(k))) for k in ("release_id", "script_sha256"))):
        raise ValueError("Verification requires a completed apply journal matching the ready plan.")
    if options.timeout <= 0:
        raise ValueError("--timeout must be positive.")
    run, args = reference_run(options, plan["source"])
    if any(pin["spark_version"] != run.get("sparkversion") for pin in plan["target"].get("provided_jars", {}).values()):
        raise ValueError("The reference Spark version differs from the reviewed cluster JARs.")
    case = yaml.safe_load(options.case.read_text(encoding="utf-8"))
    declared_zone = configured_time_zone(run)
    planned_zone = plan["source"].get("spark_configuration", {}).get(SESSION_TIME_ZONE)
    runtime = Path(__file__).with_name("verify_runtime.py")
    helper = Artifact(runtime, runtime.name, file_hash(runtime))
    try:
        inputs = [receipt["release_id"], run["id"], digest_json(args), case, helper.sha256, options.attempt]
        if not isinstance(case, dict):
            raise ValueError("Expected a verification case object.")
        check_zone = bool(declared_zone or planned_zone or case.get("check_session_time_zone"))
        if check_zone:
            inputs.append([SESSION_TIME_ZONE, declared_zone, "workload-stdout-v1"])
        if plan.get("library_scope") == "notebook":
            inputs.append(file_hash(Path(notebook.__file__)))
        identity = digest_json(inputs)
    except (TypeError, ValueError) as exc:
        raise ValueError("The verification case must contain JSON-compatible YAML values.") from exc
    report = directory / ("verify-" + identity + ".json")
    with cluster_lock(destination, notebook_attempt=identity if plan.get("library_scope") == "notebook" else None):
        state = (json.loads(report.read_text(encoding="utf-8")) if report.is_file() else
                 {"attempt_id": uuid.uuid4().hex, "identity": identity, "status": "preparing",
                  "release_id": receipt["release_id"], "applied_job_key": receipt["job_key"],
                  "cluster_key": destination["cluster_key"], "reference_run_id": run["id"],
                  "reference_duration_ms": run.get("rundurationinmilliseconds"), "reference_spark_version": run.get("sparkversion"),
                  "reference_executors": run.get("numexecutors"), "reference_time_created": run.get("timecreated"),
                  "report": str(report.resolve())})
        if state.get("identity") != identity or not re.fullmatch(r"[0-9a-f]{32}", str(state.get("attempt_id"))):
            raise ValueError("Invalid verification attempt journal.")
        replay, outputs = output_bindings(case, args, state["attempt_id"])
        config = {"attempt": state["attempt_id"], "outputs": outputs, "inputs": case.get("inputs", []),
                  "packages": import_contract(plan, case),
                  **({"provided_jars": plan["target"]["provided_jars"]} if plan["target"].get("provided_jars") else {}),
                  "check_session_time_zone": check_zone,
                  "environment": {k: v for k, v in plan["target"]["marker_environment"].items()
                                  if k not in {"python_full_version", "implementation_version"}},
                  "run_as": case.get("run_as")}
        if plan.get("library_scope") == "notebook":
            state["library_scope"] = "notebook"
            for name, digest in receipt["wheels"].items():
                config["packages"][name]["wheel_sha256"] = digest
        if state["status"] in {"passed", "failed"}:
            state.setdefault("spark_configuration", {SESSION_TIME_ZONE: {"status": "not_requested"}})
            return state
        zone = state.setdefault("spark_configuration", {}).setdefault(SESSION_TIME_ZONE, {
            "reference_configured": declared_zone, "reference_effective": None, "aidp_effective": None,
            "status": "pending" if check_zone else "not_requested"})
        state.update(outputs=outputs, inputs=config["inputs"], reference_argv_sha256=digest_json(args))
        state.pop("reason", None)
        save(report, state)
        deadline = time.monotonic() + options.timeout
        try:
            if check_zone and zone["reference_effective"] is None:
                zone["reference_log"] = REFERENCE_LOG
                try:
                    zone["reference_effective"] = reference_zone(run["id"], options.profile, options.region or destination.get("region"))
                except ValueError as exc:
                    zone.update(status="unavailable", reason=str(exc))
                    raise
                zone.update(status="pending")
                zone.pop("reason", None)
                save(report, state)
            with closing(aidp.connect(destination, options.profile)) as client:
                if not state.get("run_key") and state.get("submit_intent"):
                    state["run_key"] = attach_run(client, state)
                if not state.get("run_key"):
                    state["run_key"] = launch(client, plan, destination, receipt, state, report,
                                              replay, config, helper, deadline)
                save(report, state)
                monitor(client, state, report, config, deadline)
        except (ValueError, OSError) as exc:
            state.update(status="inconclusive", reason=str(exc))
        save(report, state)
        return state


def text_report(result):
    lines = [f"Verification {result['status']} for Data Flow run {result['reference_run_id']}"]
    zone = result.get("spark_configuration", {}).get(SESSION_TIME_ZONE)
    if zone:
        lines.append(f"{SESSION_TIME_ZONE} {zone['status']} (Data Flow submission {zone.get('reference_configured') or 'unspecified'}, "
                     f"Data Flow session {zone.get('reference_effective') or 'unobserved'}, "
                     f"AIDP session {zone.get('aidp_effective') or 'unobserved'})")
        if zone.get("reason") and zone["reason"] != result.get("reason"):
            lines.append(zone["reason"])
    if result.get("run_key"):
        lines.append(f"AIDP run {result['run_key']} ({result.get('run_status', 'submitted')})")
    if result.get("notebook_task"):
        task = result["notebook_task"]
        lines.append(f"Notebook task {task['key']} ({task['status']})")
        if task.get("evidence_error"):
            lines.append(task["evidence_error"])
    if result.get("notebook_installation"):
        install = result["notebook_installation"]
        lines.append(f"Notebook wheel installation {install['status']} ({len(install['wheels'])} staged)")
    tasks = result.get("tasks", {})
    for name, task in tasks.items():
        if task.get("evidence_error"):
            lines.append(f"{name} evidence error: {task['evidence_error']}")
        elif task.get("status") != "SUCCESS":
            lines.append(f"{name} task {task.get('status') or 'pending'}")
    probe = tasks.get("probe", {}).get("evidence", {})
    driver, executors = probe.get("driver", {}), probe.get("executors", {})
    if driver:
        lines.append(f"Driver environment and libraries {'passed' if driver.get('passed') else 'failed'}. "
                     f"Observed {len(executors)} executors ({len(probe.get('expected_executors', []))} expected).")
        environment = driver.get("environment", {})
        if environment:
            lines.append(f"{environment.get('platform_python_implementation')} {environment.get('python_full_version')} "
                         f"on {environment.get('platform_system')} {environment.get('platform_machine')}.")
        for node, checks in [("driver", driver), *executors.items()]:
            for key, mismatch in checks.get("environment_mismatches", {}).items():
                lines.append(f"{node} expected {key} {mismatch['expected']}, found {mismatch['observed']}.")
            for name, package in checks.get("packages", {}).items():
                if not package.get("passed"):
                    lines.append(f"{node} could not verify {name}: {package.get('error', 'import or version check failed')}")
    if probe.get("missing_executors"):
        lines.append("Missing executor evidence for " + ", ".join(probe["missing_executors"]))
    for name, check in probe.get("sinks", {}).items():
        if check != "ready":
            lines.append(f"{name} sink check: {check}")
    comparison = tasks.get("compare", {}).get("evidence", {}).get("outputs", {})
    for name, item in comparison.items():
        detail = (f"{item['reference_only']} reference-only, {item.get('test_only', '?')} test-only"
                  if "reference_only" in item else item.get("error", "different schemas"))
        lines.append(f"{name}: {'match' if item.get('passed') else 'mismatch'} "
                     f"(reference rows {item.get('reference_rows', '?')}, test rows {item.get('test_rows', '?')}, {detail})")
    if result.get("reason"):
        lines.append(result["reason"])
    lines.append("Report: " + result["report"])
    return "\n".join(lines)
