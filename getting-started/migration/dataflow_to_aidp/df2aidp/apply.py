"""Apply a ready dependency plan to an existing AIDP cluster and workspace."""

import json
import os
import re
import stat
import tempfile
import time
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path, PurePosixPath

import yaml
from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import InvalidWheelFilename, canonicalize_name, parse_wheel_filename
from packaging.version import Version

from . import aidp, notebook
from .artifacts import prepare_script, prepare_wheels, validate_plan
from .source import SESSION_TIME_ZONE, archive_path, digest_json
from .target import Target


def deployment_config(config):
    if not isinstance(config, dict):
        raise ValueError("Expected a target deployment mapping.")
    allowed = {"instance_id", "workspace_key", "cluster_key", "workspace_folder", "region", "run_as", "spark_version"}
    if set(config) - allowed:
        raise ValueError("Unknown deployment fields: " + ", ".join(sorted(map(str, set(config) - allowed))))
    for key in ("instance_id", "workspace_key", "cluster_key"):
        if not isinstance(config.get(key), str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", config[key]):
            raise ValueError(f"Set deployment.{key} to the existing AIDP resource identifier.")
    folder = config.get("workspace_folder")
    if (not isinstance(folder, str) or not folder.startswith("/Workspace/") or not folder.isascii()
            or not folder.isprintable() or "\\" in folder or any(s in ("", ".", "..") for s in folder[1:].split("/"))):
        raise ValueError("Set deployment.workspace_folder to an existing absolute /Workspace/... folder.")
    if "region" in config and not re.fullmatch(r"[a-z][a-z0-9-]+", str(config["region"])):
        raise ValueError("Invalid deployment region.")
    for key in ("run_as", "spark_version"):
        if key in config and (not isinstance(config[key], str) or not config[key].strip()):
            raise ValueError(f"Set deployment.{key} to a nonempty string.")
    return dict(config)


def destination_for(plan, options):
    pinned = plan.get("deployment")
    config = pinned
    if options.target:
        profile = yaml.safe_load(options.target.read_text(encoding="utf-8"))
        if not isinstance(profile, dict) or "deployment" not in profile:
            raise ValueError("Supply a target profile with a deployment section.")
        if set(profile) - {"deployment"} and Target.from_config(profile).as_dict() != plan["target"]:
            raise ValueError("Target runtime differs from the ready plan.")
        config = profile["deployment"]
        if pinned is not None and pinned != config:
            raise ValueError("Target deployment differs from the ready plan.")
    if config is None:
        raise ValueError("Supply --target target.yaml with the cluster and workspace deployment settings.")
    destination = deployment_config(config)
    if options.region:
        if destination.get("region", options.region) != options.region:
            raise ValueError("--region differs from the planned deployment region.")
        destination = deployment_config({**destination, "region": options.region})
    return destination


def _windows_file_lock(handle, shared):
    import ctypes
    from ctypes import wintypes
    import msvcrt

    class Overlapped(ctypes.Structure):
        _fields_ = [("internal", ctypes.c_size_t), ("internal_high", ctypes.c_size_t),
                    ("offset", wintypes.DWORD), ("offset_high", wintypes.DWORD), ("event", wintypes.HANDLE)]

    lock = ctypes.WinDLL("kernel32", use_last_error=True).LockFileEx
    lock.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(Overlapped)]
    lock.restype = wintypes.BOOL
    fail_immediately, exclusive = 1, 2
    flags = fail_immediately if shared else fail_immediately | exclusive
    if not lock(msvcrt.get_osfhandle(handle.fileno()), flags, 0, 1, 0, ctypes.byref(Overlapped())):
        raise ctypes.WinError(ctypes.get_last_error())


@contextmanager
def _file_lock(path, shared, description):
    with path.open("a+b") as handle:
        try:
            if os.name == "nt":
                _windows_file_lock(handle, shared)
            else:
                import fcntl
                mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
                fcntl.flock(handle, mode | fcntl.LOCK_NB)
        except OSError as exc:
            raise ValueError(f"Another df2aidp command owns the {description} lock on this host.") from exc
        yield


@contextmanager
def cluster_lock(destination, *, notebook_attempt=None):
    owner = str(os.getuid()) if os.name != "nt" else "user"
    directory = Path(tempfile.gettempdir()) / ("df2aidp-locks-" + owner)
    directory.mkdir(mode=0o700, exist_ok=True)
    info = directory.lstat()
    private = os.name == "nt" or (info.st_uid == os.getuid() and not info.st_mode & 0o077)
    if not stat.S_ISDIR(info.st_mode) or not private:
        raise ValueError("The cluster lock directory must be private to the deploying user.")
    identity = [destination[key] for key in ("instance_id", "workspace_key", "cluster_key")]
    with ExitStack() as locks:
        cluster_file = directory / (digest_json(identity) + ".lock")
        locks.enter_context(_file_lock(cluster_file, notebook_attempt is not None, "target cluster"))
        if notebook_attempt is not None:
            # Other notebook releases can use this cluster. Exactly one command owns an attempt's journal and submission.
            attempt_file = directory / (digest_json([*identity, "verify", notebook_attempt]) + ".lock")
            locks.enter_context(_file_lock(attempt_file, False, "notebook verification attempt"))
        yield


def save(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(data, file, indent=2, sort_keys=True)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
            file.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def check_cluster(client, destination):
    cluster = client.get_cluster()
    if cluster.get("key") != destination["cluster_key"] or cluster.get("sourceApi", "CLUSTER_API") != "CLUSTER_API":
        raise ValueError("The destination must be the specified workspace Spark cluster.")
    runtime = cluster.get("clusterRuntimeConfig") or {}
    if runtime.get("type", "SPARK") != "SPARK":
        raise ValueError("The target cluster does not use the Spark runtime.")
    if destination.get("spark_version") and runtime.get("sparkVersion") != destination["spark_version"]:
        raise ValueError("The cluster's Spark version differs from the deployment profile.")
    return cluster.get("state")


def wait(deadline, message):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ValueError(f"Timed out waiting for {message}. Rerun the command to resume.")
    time.sleep(min(5, remaining))


def active_cluster(client, destination, deadline):
    while True:
        state = check_cluster(client, destination)
        if state == "ACTIVE":
            return
        if state not in {"RESTARTING", "UPDATING", "STARTING", "CREATING", "ACCEPTED"}:
            raise ValueError(f"Target cluster is {state}. Make the designated compute active and rerun apply.")
        wait(deadline, "active target compute")


def library_states(client, wheel_paths, provided):
    states = {}
    for item in client.libraries():
        status, path = item.get("status"), item.get("path") or ""
        if status == "DELETED":
            continue
        version = None
        if item.get("type") == "PYPI":
            try:
                requirement = Requirement(item.get("pythonPackage") or "")
            except InvalidRequirement:
                continue
            name = canonicalize_name(requirement.name)
            pins = list(requirement.specifier)
            if len(pins) == 1 and pins[0].operator == "==" and "*" not in pins[0].version and not requirement.url:
                version = Version(pins[0].version)
        elif path.lower().endswith(".whl"):
            try:
                name, version, _, _ = parse_wheel_filename(PurePosixPath(path).name)
            except InvalidWheelFilename:
                continue
        else:
            continue
        if name in provided and version == Version(provided[name]) and status == "INSTALLED":
            continue
        if name in wheel_paths and item.get("type") == "WORKSPACE_FILE" and path == wheel_paths[name]:
            if name in states:
                raise ValueError(f"Several active cluster registrations exist for {name}.")
            if status not in {"PENDING", "RESOLVING", "INSTALLING", "INSTALLED", "INSTALL_ON_RESTART"}:
                raise ValueError(f"Cluster library {name} is {status}. Inspect its installation on the target cluster.")
            states[name] = status
        elif name in wheel_paths or name in provided:
            raise ValueError(f"Cluster already has a conflicting registration for {name}. Select matching compute.")
    return states


def check_provided_jars(client, target, destination):
    pins = target.get("provided_jars", {})
    if not pins:
        return
    libraries = client.libraries()
    for member, pin in pins.items():
        if pin["spark_version"] != destination.get("spark_version"):
            raise ValueError(f"Pin deployment.spark_version to the reviewed Spark version for {member}.")
        path = pin["workspace_path"]
        matches = [item for item in libraries if item.get("path") == path and item.get("status") != "DELETED"]
        if len(matches) != 1 or matches[0].get("type") != "WORKSPACE_FILE" or matches[0].get("status") != "INSTALLED":
            raise ValueError(f"The reviewed cluster JAR must be installed at {path} before deployment.")
        if client.object_info(path) != ("FILE", pin["sha256"]):
            raise ValueError(f"Cluster JAR {member} differs from the reviewed workspace file.")


def install_libraries(client, paths, dependencies, provided, destination, options, journal, journal_path, deadline):
    while paths:
        states = library_states(client, paths, provided)
        remaining = {name for name in paths if states.get(name) != "INSTALLED"}
        # After confirmation, a removed library is eligible for a new installation on a later apply.
        journal["confirmed"] = sorted(set(journal["confirmed"]).union(paths.keys() - remaining))
        if not remaining:
            break
        ready = sorted(name for name in remaining if not dependencies[name].intersection(remaining))
        # A cyclic remainder has to be submitted together. AIDP accepts at most 100 entries per patch.
        wave = ready or sorted(remaining)
        missing = [name for name in wave if name not in states
                   and (name not in journal["accepted"] or name in journal["confirmed"])][:100]
        if missing:
            journal["install_intent"] = missing
            save(journal_path, journal)
            operation = client.install([paths[name] for name in missing])
            journal["accepted"].update(dict.fromkeys(missing, operation))
            journal["confirmed"] = sorted(set(journal["confirmed"]).difference(missing))
            journal["install_generation"] += 1
            journal.pop("install_intent")
            save(journal_path, journal)
            continue
        restart = sorted(name for name in wave if states.get(name) == "INSTALL_ON_RESTART")
        if restart:
            if not options.allow_restart:
                raise ValueError("AIDP requires a cluster restart for " + ", ".join(restart)
                                 + ". Restart at an appropriate time and rerun, or use --allow-restart on idle compute.")
            # Tie a restart to this installation wave, even if the state takes time to become visible.
            token = digest_json([journal["release_id"], "restart", journal["install_generation"]])
            if token not in journal["restarts"]:
                active_cluster(client, destination, deadline)
                journal["restart_intent"] = token
                save(journal_path, journal)
                journal["restarts"][token] = client.restart(token)
                journal.pop("restart_intent")
                save(journal_path, journal)
            active_cluster(client, destination, deadline)
        wait(deadline, "cluster libraries " + ", ".join(wave))


def job_spec(destination, folder, script, args, release, *, notebook_path=None):
    mount = folder + "/" + script.name
    cluster = {"clusterKey": destination["cluster_key"]}
    stem = re.sub(r"[^a-zA-Z0-9_-]+", "_", PurePosixPath(script.name).stem)[:80]
    task = {"taskKey": "main", "runIf": "ALL_SUCCESS", "cluster": cluster, "source": "WORKSPACE", "maxRetries": 0}
    if notebook_path:
        task.update(type="NOTEBOOK_TASK", notebookPath=notebook_path)
    else:
        task.update(type="PYTHON_TASK", filePath=mount, isStreaming=False, commandLineArguments=json.dumps([mount, *args]))
    spec = {"name": f"df2aidp_{stem}_{release[:24]}", "path": folder, "description": "df2aidp release " + release,
            "maxConcurrentRuns": 1, "jobClusters": [cluster], "tasks": [task]}
    if destination.get("run_as"):
        spec["runAs"] = destination["run_as"]
    return spec


def verify_job(actual, spec, key):
    tasks = actual.get("tasks") or []
    expected_tasks = {t["taskKey"]: t for t in spec["tasks"]}
    cluster_key = spec["jobClusters"][0]["clusterKey"]
    clusters = actual.get("jobClusters") or []
    if (actual.get("key") != key or actual.get("schedule") is not None or actual.get("continuous") is not None
            or any(actual.get(k) != spec[k] for k in ("name", "description", "maxConcurrentRuns"))
            or (actual.get("path") or "").rstrip("/") != spec["path"]
            or ("runAs" in spec and actual.get("runAs") != spec["runAs"])
            or len(clusters) != 1 or clusters[0].get("clusterKey") != cluster_key or clusters[0].get("newCluster")
            or len(tasks) != len(expected_tasks) or {t.get("taskKey") for t in tasks} != expected_tasks.keys()):
        raise ValueError("Existing job differs from the unscheduled release definition. Inspect its settings.")
    for task in tasks:
        expected = expected_tasks[task["taskKey"]]
        links = [(link.get("taskKey"), link.get("outcome")) for link in task.get("dependsOn") or []]
        path_key = "notebookPath" if expected["type"] == "NOTEBOOK_TASK" else "filePath"
        if (any(task.get(k) != expected[k] for k in ("type", "runIf", "source", path_key, "maxRetries"))
                or task.get("isStreaming") or (task.get("cluster") or {}).get("newCluster")
                or links != [(link["taskKey"], None) for link in expected.get("dependsOn", [])]
                or (task.get("cluster") or {}).get("clusterKey") != cluster_key
                or json.loads(task.get("commandLineArguments") or "null") != json.loads(expected.get("commandLineArguments", "null"))):
            raise ValueError("Existing task differs from the release entry point, arguments, dependencies or compute.")


def read_job(client, key, spec, deadline, creating):
    while True:
        try:
            job = client.get_job(key)
        except aidp.ServiceError as exc:
            if exc.status != 404 or not creating:
                raise
        else:
            if (len(job.get("tasks") or []) >= len(spec["tasks"]) or not creating or job.get("schedule") is not None
                    or job.get("continuous") is not None):
                verify_job(job, spec, key)
                return
        wait(deadline, "the created job's Python task")


def release_id(destination, plan, script, args, hashes):
    return release_from_arguments_hash(destination, plan, script, digest_json(args), hashes)


def release_from_arguments_hash(destination, plan, script, arguments_hash, hashes):
    source = plan["source"]
    if source.get("spark_configuration") == {SESSION_TIME_ZONE: None}:
        # Preserve the job identity of plans created before session settings were recorded.
        source = {key: value for key, value in source.items() if key != "spark_configuration"}
    inputs = [1, destination, source, plan["target"], plan["archive"]["sha256"],
              script.name, script.sha256, arguments_hash, hashes]
    if plan.get("library_scope") == "notebook":
        inputs.extend(["notebook", plan["notebook_recipe_sha256"]])
    return digest_json(inputs)


def deploy(client, destination, plan, script, args, wheels, dependencies, options, journal_path):
    hashes = {name: wheel.sha256 for name, wheel in wheels.items()}
    release = release_id(destination, plan, script, args, hashes)
    root = destination["workspace_folder"]
    folder = root + "/df2aidp_" + release[:24]
    paths = {name: f"{root}/wheel_{wheel.sha256}/{wheel.name}" for name, wheel in wheels.items()}
    script_path = f"{folder}/{script.name}"
    book = folder + "/application.ipynb" if plan.get("library_scope") == "notebook" else None
    requirements_path = folder + "/requirements.txt" if book and wheels else None
    if any(len(path) > 1024 for path in [*paths.values(), script_path, book or "", requirements_path or ""]):
        raise ValueError("Staged object path exceeds AIDP's 1024-character limit. Choose a shorter workspace folder.")
    spec = job_spec(destination, folder, script, args, release, notebook_path=book)
    journal = {"release_id": release, "script_sha256": script.sha256, "archive_sha256": plan["archive"]["sha256"],
               "wheels": hashes, "accepted": {}, "confirmed": [], "install_generation": 0,
               "restarts": {}, "job_key": None}
    if journal_path.exists():
        journal = json.loads(journal_path.read_text(encoding="utf-8"))
        if not isinstance(journal, dict) or journal.get("release_id") != release:
            raise ValueError("Source bytes or settings changed since this apply began. Pin the new inputs in a new plan.")
    deadline = time.monotonic() + options.timeout
    active_cluster(client, destination, deadline)
    check_provided_jars(client, plan["target"], destination)
    provided = plan["target"]["provided_packages"]
    if not book:
        library_states(client, paths, provided)
    key = journal["job_key"] or client.find_job(spec["name"])
    if key:
        read_job(client, key, spec, deadline, creating=bool(journal.get("job_intent")))
    if client.object_info(root) != ("FOLDER", None):
        raise ValueError(f"Target workspace folder {root!r} does not exist or cannot be read.")
    save(journal_path, journal)
    client.ensure_object(folder)
    client.ensure_object(script_path, script)
    for name, wheel in wheels.items():
        file_path = paths[name]
        client.ensure_object(file_path.rsplit("/", 1)[0])
        client.ensure_object(file_path, wheel)
    if book:
        zone = plan["source"].get("spark_configuration", {}).get(SESSION_TIME_ZONE)
        if requirements_path:
            notebook.stage_bytes(client, script.path.parent, requirements_path, notebook.requirements(paths, hashes))
        content = notebook.render(script_path, script.sha256, args, requirements_path, hashes, session_time_zone=zone)
        journal.update(script_name=script.name, library_scope="notebook",
                       spark_configuration={SESSION_TIME_ZONE: zone} if zone is not None else {},
                       notebook_sha256=notebook.stage_bytes(client, script.path.parent, book, content))
    else:
        install_libraries(client, paths, dependencies, provided, destination, options, journal, journal_path, deadline)
        active_cluster(client, destination, deadline)
        installed = library_states(client, paths, provided)
        if any(installed.get(name) != "INSTALLED" for name in paths):
            raise ValueError("Cluster library state changed before job creation. Rerun apply to reconcile.")
    if not key:
        journal["job_intent"] = spec["name"]
        save(journal_path, journal)
        key = client.create_job(spec, release)
    journal["job_key"] = key
    save(journal_path, journal)
    read_job(client, key, spec, deadline, creating=bool(journal.pop("job_intent", None)))
    save(journal_path, journal)
    installer_dependencies = {canonicalize_name(lib["name"]): lib["notebook_installer_action"]
                              for lib in plan["libraries"] if lib.get("notebook_installer_action")}
    return {"status": "applied", "release_id": release, "job_key": key, "job_name": spec["name"], "scheduled": False,
            "cluster_key": destination["cluster_key"], "script": script_path,
            "script_sha256": script.sha256, "installed": {} if book else paths,
            **({"provided_jars": plan["target"]["provided_jars"]} if plan["target"].get("provided_jars") else {}),
            **({"library_scope": "notebook", "notebook": book, "staged_wheels": paths,
                "spark_configuration": journal["spark_configuration"]} if book else {}),
            **({"notebook_installer_dependencies": installer_dependencies} if installer_dependencies else {}),
            "runtime_provided": {k: v for k, v in provided.items() if k not in paths or k in installer_dependencies},
            "journal": str(journal_path.resolve())}


def apply_plan(options):
    plan = json.loads(options.plan.read_text(encoding="utf-8"))
    target = validate_plan(plan)
    zone = plan["source"].get("spark_configuration", {}).get(SESSION_TIME_ZONE)
    if plan.get("library_scope") == "notebook" and plan.get("notebook_recipe_sha256") != notebook.recipe_digest(zone):
        raise ValueError("The notebook bootstrap changed. Generate a fresh notebook plan before applying.")
    destination = destination_for(plan, options)
    if options.timeout <= 0:
        raise ValueError("--timeout must be positive.")
    directory = options.state_dir or options.plan.parent / ".df2aidp"
    journal_path = directory / (digest_json([plan, destination]) + ".json")
    with tempfile.TemporaryDirectory(prefix="df2aidp-") as temp:
        scratch = Path(temp)
        deployment_uri = plan["archive"].get("deployment_uri")
        archive = archive_path(options, deployment_uri or plan["source"].get("archive_uri"), scratch)
        wheels, dependencies = prepare_wheels(plan, archive, target, scratch)
        script, args = prepare_script(options, plan["source"], scratch, require_source_archive=bool(deployment_uri))
        with cluster_lock(destination), closing(aidp.connect(destination, options.profile)) as client:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            return deploy(client, destination, plan, script, args, wheels, dependencies, options, journal_path)
