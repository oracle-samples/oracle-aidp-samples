"""Read Data Flow metadata and the effective archive through local files or the OCI CLI."""

import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit


SESSION_TIME_ZONE = "spark.sql.session.timeZone"
ARCHITECTURES = {"amd64": "amd64", "x86_64": "amd64", "arm64": "arm64", "aarch64": "arm64"}


def submit_tokens(execute):
    """Separate the supported Spark setting from the original Python invocation."""
    if not isinstance(execute, str):
        raise ValueError("Expected a string for Data Flow execute.")
    args = shlex.split(execute)
    tokens = iter(args[1:] if args[:1] == ["spark-submit"] else args)
    invocation, zone = [], None
    for token in tokens:
        if object_reference(token) and token.lower().endswith(".py"):
            invocation.extend([token, *tokens])
            break
        if token == "--conf":
            option = next(tokens, "")
            if option.startswith(SESSION_TIME_ZONE + "="):
                zone = option.split("=", 1)[1]
            else:
                invocation.extend([token, option])
        elif token.startswith("--conf=" + SESSION_TIME_ZONE + "="):
            zone = token.split("=", 2)[2]
        else:
            invocation.append(token)
    return invocation, zone


def configured_time_zone(resource):
    configuration = resource.get("configuration")
    if configuration is None:
        configuration = {}
    if not isinstance(configuration, dict):
        raise ValueError("Expected a Data Flow configuration object.")
    _, override = submit_tokens(resource.get("execute") or "")
    value = configuration.get(SESSION_TIME_ZONE) if override is None else override
    if value is not None and (not isinstance(value, str) or not value.strip()):
        raise ValueError(f"Expected a nonempty string for {SESSION_TIME_ZONE}.")
    return value


def oci_read(options, command):
    # Search explicit PATH directories. Windows can otherwise prepend the working directory.
    executable = None
    program = "oci.exe" if os.name == "nt" else "oci"
    for directory in os.get_exec_path():
        if os.path.isabs(directory) and not (os.name == "nt" and Path(directory).resolve() == Path.cwd()):
            executable = shutil.which(os.path.join(directory, program))
            if executable:
                break
    if not executable:
        raise ValueError("Install the OCI CLI on PATH or supply exported JSON and local artifacts.")
    args = [executable, *command, "--output", "json"]
    for name in ("profile", "region"):
        if getattr(options, name):
            args.extend(["--" + name, getattr(options, name)])
    try:
        result = subprocess.run(args, capture_output=True, timeout=600)
    except FileNotFoundError as exc:
        raise ValueError("Install the OCI CLI or supply exported JSON and a local --archive.") from exc
    if result.returncode:
        operation = " ".join(command[:3])
        raise ValueError(f"OCI {operation} failed (exit {result.returncode}). Check the resource, profile, region and read permissions.")
    return result.stdout


def resource(options, kind):
    path = getattr(options, kind)
    ocid = getattr(options, kind + "_id")
    if not path and not ocid:
        return None
    return read_resource(options, kind, path, ocid)


def read_resource(options, kind, path, ocid):
    raw = (Path(path).read_bytes() if path else
           oci_read(options, ["data-flow", kind, "get", "--" + kind + "-id", ocid]))
    data = json.loads(raw)
    if isinstance(data, dict):
        data = data.get("data", data)
    if not isinstance(data, dict):
        raise ValueError(f"Expected a Data Flow {kind} JSON object.")
    # OCI CLI, SDK and REST exports use kebab-case, snake_case and camelCase respectively.
    return {key.replace("-", "").replace("_", "").lower(): value for key, value in data.items()}


def object_reference(value):
    if isinstance(value, str) and value.startswith("oci://") and not any(char in value for char in "?#"):
        return value
    return None


def archive_variants(resource):
    """Return the explicit run override, if any, and the architecture-to-object mapping."""
    raw = resource.get("archiveuri")
    if raw is not None and not isinstance(raw, str):
        raise ValueError("archiveUri must be a string.")
    objects = re.split(r"\s*,\s*(?=[A-Za-z][A-Za-z0-9+.-]*://)", raw.strip()) if raw else []
    config = resource.get("configuration") or {}
    if not isinstance(config, dict):
        raise ValueError("Expected a Data Flow configuration object.")
    keys = {"amd64": "spark.customer.archive.amd", "arm64": "spark.customer.archive.arm"}
    variants = {arch: config[key] for arch, key in keys.items() if key in config}
    if not variants and len(objects) <= 1:
        return object_reference(raw), {}
    for uri in [*objects, *variants.values()]:
        if not object_reference(uri):
            raise ValueError("Architecture-specific archives must use explicit OCI ZIP object URIs.")
        parsed = urlsplit(uri)
        if (not re.fullmatch(r"[^@/\s]+@[^@/\s]+", parsed.netloc)
                or not unquote(parsed.path).lower().endswith(".zip")):
            raise ValueError("Invalid architecture-specific OCI ZIP object URI.")
    if not variants:
        for uri in objects:
            basename = unquote(urlsplit(uri).path).rsplit("/", 1)[-1].lower()
            labels = re.findall(r"(?<![a-z0-9])(amd64|x86_64|arm64|aarch64)(?![a-z0-9])", basename)
            if len(labels) != 1 or ARCHITECTURES[labels[0]] in variants:
                raise ValueError("Ambiguous archive list. Label one ZIP per architecture or supply the Data Flow archive configuration.")
            variants[ARCHITECTURES[labels[0]]] = uri
    if (set(variants) != set(keys) or len(set(variants.values())) != 2 or len(objects) > 2
            or (len(objects) == 2 and set(objects) != set(variants.values()))
            or (len(objects) == 1 and objects[0] not in variants.values())):
        raise ValueError("The Data Flow archive declaration must identify one distinct AMD64 and ARM64 ZIP.")
    return (objects[0] if len(objects) == 1 else None), variants


def matches_archive(source, resource, *, require_selected=False):
    """Match a declaration, or require proof of the effective branch for a reference run."""
    selection = source.get("archive_selection")
    if selection is None:
        return not source.get("archive_uri") or source["archive_uri"] == resource.get("archiveuri")
    single, variants = archive_variants(resource)
    if variants and variants != selection["variants"]:
        return False
    if single:
        return single == source["archive_uri"]
    return bool(variants) and not require_selected


def digest_json(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def launch_arguments(effective):
    """Resolve the single Python entry point and its argv without invoking a shell."""
    uri = effective.get("fileuri")
    args = effective.get("arguments")
    args = [] if args is None else args
    execute = effective.get("execute")
    if execute:
        tokens, _ = submit_tokens(execute)
        if not tokens or not object_reference(tokens[0]) or not tokens[0].lower().endswith(".py"):
            raise ValueError("The Data Flow execute command needs an explicit migration of its Spark submit options.")
        uri, args = tokens[0], tokens[1:]
    if not isinstance(args, list) or any(not isinstance(arg, str) for arg in args):
        raise ValueError("Expected an ordered list of Data Flow argument strings.")
    parameters = effective.get("parameters") or []
    if not isinstance(parameters, list):
        raise ValueError("Expected a list of Data Flow parameters.")
    values = {}
    for item in parameters:
        if (not isinstance(item, dict) or not isinstance(item.get("name"), str)
                or not isinstance(item.get("value"), str) or item["name"] in values):
            raise ValueError("Expected unique Data Flow parameters with string names and values.")
        values[item["name"]] = item["value"]

    def substitute(match):
        if match[1] not in values:
            raise ValueError("An argument references a Data Flow parameter with no recorded value.")
        return values[match[1]]

    resolved = [re.sub(r"\$\{([^{}]+)\}", substitute, arg) for arg in args]
    if any("{{" in arg or "\x00" in arg for arg in resolved):
        raise ValueError("A source argument contains a reserved AIDP template expression or null byte.")
    return object_reference(uri), resolved


def submission(options, target):
    application = resource(options, "application")
    run = resource(options, "run")
    if application is None and run is None:
        raise ValueError("Supply --application, --run, --application-id or --run-id.")
    if application is not None and run is not None:
        if not application.get("id") or run.get("applicationid") != application["id"]:
            raise ValueError("The run's applicationId must match the supplied application ID.")
    effective = run if run is not None else application
    archive = effective.get("archiveuri")
    if archive is not None and not isinstance(archive, str):
        raise ValueError("archiveUri must be a string.")
    file_uri = effective.get("fileuri")
    language = effective.get("language")
    if not language and isinstance(file_uri, str) and file_uri.lower().endswith(".py"):
        language = "PYTHON"
    source = {
        "kind": "run" if run is not None else "application",
        "id": effective.get("id"),
        "application_id": effective.get("applicationid") if run is not None else effective.get("id"),
        "language": language,
        "spark_version": effective.get("sparkversion"),
        "archive_uri": object_reference(archive),
        "file_uri": object_reference(file_uri),
    }
    try:
        script_uri, args = launch_arguments(effective)
        source["file_uri"] = script_uri
        source["launch"] = {"argument_count": len(args), "arguments_sha256": digest_json(args)}
        if not language and script_uri and script_uri.lower().endswith(".py"):
            language = source["language"] = "PYTHON"
    except ValueError as exc:
        source["launch"] = {"issue": str(exc)}
    unsupported = []
    if str(language).upper() != "PYTHON":
        unsupported.append("Select a Python Data Flow application or run with a Python entry point.")
    if str(effective.get("type") or "BATCH").upper() != "BATCH":
        unsupported.append("This planner supports batch submissions.")
    external = []
    try:
        single, variants = archive_variants(effective)
        if run is not None and application is not None and single and not variants:
            # A run can pin one branch of its application's pair, or replace it altogether.
            try:
                _, declared = archive_variants(application)
            except ValueError:
                declared = {}
            if single in declared.values():
                variants = declared
        if variants:
            arch = ARCHITECTURES.get(target.environment.get("platform_machine", "").lower())
            source["archive_selection"] = {"architecture": arch, "variants": variants}
            selected = variants.get(arch)
            source["archive_uri"] = selected
            if not selected:
                external.append("Set the target platform_machine or native supported_tags to select the AMD64 or ARM64 archive.")
            elif single and selected != single:
                source["archive_uri"] = None
                external.append("The source override uses a different archive from the target architecture. Supply a matching reference.")
    except ValueError as exc:
        source["archive_uri"] = None
        unsupported.append(str(exc))
    flags = {"--archives", "--files", "--jars", "--packages", "--py-files"}
    conf_keys = {"spark.archives", "spark.files", "spark.jars", "spark.jars.packages", "spark.submit.pyFiles"}
    configuration = effective.get("configuration") or {}
    if not isinstance(configuration, dict):
        raise ValueError("Expected a Data Flow configuration object.")
    for key in sorted(conf_keys.intersection(configuration)):
        external.append(f"Inspect dependencies referenced outside the ZIP by {key}.")
    handled = conf_keys | {SESSION_TIME_ZONE, "spark.customer.archive.amd", "spark.customer.archive.arm"}
    for key in sorted(configuration.keys() - handled):
        external.append(f"Spark setting {key} is not migrated. Review it for the target session or cluster.")
    execute = effective.get("execute") or ""
    if not isinstance(execute, str):
        raise ValueError("Expected a string for Data Flow execute.")
    source["spark_configuration"] = {SESSION_TIME_ZONE: configured_time_zone(effective)}
    tokens = shlex.split(execute)
    previous = None
    for token in tokens:
        if object_reference(token) and token.lower().endswith(".py"):
            break
        key = token.removeprefix("--conf=").split("=", 1)[0]
        if key in flags or key in conf_keys:
            external.append(f"Inspect dependencies referenced outside the ZIP by {key}.")
        elif (previous == "--conf" or token.startswith("--conf=")) and key not in handled and "=" in token:
            external.append(f"Spark setting {key} is not migrated. Review it for the target session or cluster.")
        previous = token
    return source, unsupported, sorted(set(external))


def validate_deployment_archive(reference, source):
    if not object_reference(reference):
        raise ValueError("The deployment archive must be an OCI ZIP object URI.")
    uri = urlsplit(reference)
    if (not re.fullmatch(r"[A-Za-z0-9_.-]+@[A-Za-z0-9_-]+", uri.netloc)
            or not unquote(uri.path).lower().endswith(".zip")
            or re.search(r",\s*[A-Za-z][A-Za-z0-9+.-]*://", reference)):
        raise ValueError("Specify a single OCI ZIP object as the deployment archive.")
    if not source.get("archive_uri") or source["archive_uri"] == reference:
        raise ValueError("A replacement deployment archive requires a distinct recorded Data Flow archive URI.")


def archive_path(options, reference, scratch):
    if options.archive:
        return options.archive
    return download_object(options, reference, scratch / "archive.zip", "--archive")


def download_object(options, reference, path, option):
    uri = urlsplit(reference or "")
    bucket, separator, namespace = uri.netloc.partition("@")
    if uri.scheme != "oci" or not separator or not bucket or not namespace or not uri.path[1:] or uri.query or uri.fragment:
        raise ValueError(f"Supply {option} or an Object Storage URI of the form oci://bucket@namespace/object.")
    oci_read(options, ["os", "object", "get", "--namespace-name", namespace, "--bucket-name", bucket,
                       "--name", unquote(uri.path[1:]), "--file", str(path)])
    return path
