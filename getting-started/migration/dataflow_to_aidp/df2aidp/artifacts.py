"""Materialize only the artifacts authorized by a reproducible, ready plan."""

import base64
import csv
import io
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit
from zipfile import ZipFile, ZipInfo

from packaging.utils import canonicalize_name

from .archive import check_archive_platform, stream_digest
from .plan import ACTIONS, USABLE, assess_archive
from .source import (ARCHITECTURES, SESSION_TIME_ZONE, archive_variants, configured_time_zone, digest_json,
                     download_object, launch_arguments, matches_archive, read_resource, validate_deployment_archive)
from .target import Target


@dataclass(frozen=True)
class Artifact:
    path: Path
    name: str
    sha256: str


def file_hash(path):
    with path.open("rb") as stream:
        return stream_digest(stream)[1]


def entry_name(name):
    if (not isinstance(name, str) or not re.fullmatch(r"[\x20-\x7e]+\.py", name, re.IGNORECASE)
            or "/" in name or "\\" in name or name.startswith(".") or len(name) > 255):
        raise ValueError("The entry point must have a workspace-compatible Python filename.")
    return name


def validate_plan(plan):
    if (not isinstance(plan, dict) or plan.get("schema_version") != 1 or plan.get("scope") != "archive_libraries"
            or plan.get("status") != "ready" or plan.get("findings") != []):
        status = plan.get("status") if isinstance(plan, dict) else None
        raise ValueError("This operation requires a ready df2aidp archive plan. "
                         f"Plan status is {status!r}. Check the findings in plan.json.")
    if plan.get("library_scope", "cluster") not in ("cluster", "notebook"):
        raise ValueError("Unknown library scope in plan.")
    if plan.get("library_scope") == "notebook" and not re.fullmatch(r"[0-9a-f]{64}", str(plan.get("notebook_recipe_sha256"))):
        raise ValueError("The notebook plan must identify its bootstrap. Generate a new notebook plan.")
    for field in ("source", "target", "archive", "summary"):
        if not isinstance(plan.get(field), dict):
            raise ValueError(f"Invalid {field} in plan.")
    if plan["archive"].get("inspection") == "incomplete":
        raise ValueError("Archive inspection must complete before deployment or verification.")
    source = plan["source"]
    if "deployment_uri" in plan["archive"]:
        validate_deployment_archive(plan["archive"]["deployment_uri"], source)
    if "spark_configuration" in source:
        conf = source["spark_configuration"]
        if not isinstance(conf, dict) or set(conf) != {SESSION_TIME_ZONE}:
            raise ValueError("Invalid source Spark configuration in plan.")
        configured_time_zone({"configuration": conf})
    if source.get("kind") not in ("run", "application") or str(source.get("language")).upper() != "PYTHON":
        raise ValueError("Apply requires a Python application or run.")
    if any(source.get(k) is not None and not isinstance(source[k], str)
           for k in ("id", "application_id", "file_uri", "archive_uri")):
        raise ValueError("Invalid Data Flow source identifiers or URIs in plan.")
    if not isinstance(plan.get("libraries"), list) or any(
        not isinstance(lib, dict) or lib.get("action") not in USABLE for lib in plan["libraries"]
    ):
        raise ValueError("Resolve every library decision before applying.")
    snapshot = plan["target"]
    markers = snapshot.get("marker_environment")
    if not isinstance(markers, dict) or not re.fullmatch(r"[0-9a-f]{64}", str(plan["archive"].get("sha256"))):
        raise ValueError("Invalid target environment or archive SHA-256 in plan.")
    target = Target.from_config({**markers, **snapshot})
    if target.as_dict() != snapshot:
        raise ValueError("Invalid target runtime snapshot in plan.")
    if "archive_selection" in source:
        selection = source["archive_selection"]
        arch = ARCHITECTURES.get(target.environment.get("platform_machine", ""))
        if not isinstance(selection, dict) or set(selection) != {"architecture", "variants"}:
            raise ValueError("Invalid architecture-specific archive selection.")
        variants = selection["variants"]
        if (not isinstance(variants, dict) or set(variants) != {"amd64", "arm64"} or not arch
                or arch != selection["architecture"] or variants[arch] != source.get("archive_uri")):
            raise ValueError("Archive selection differs from the target architecture.")
        archive_variants({"configuration": {"spark.customer.archive.amd": variants["amd64"],
                                            "spark.customer.archive.arm": variants["arm64"]}})
    if any(pin["spark_version"] != source.get("spark_version") for pin in target.provided_jars.values()):
        raise ValueError("The source Spark version differs from the reviewed cluster JARs.")
    return target


def reconstruct(index, lib, destination):
    parent, _, metadata = lib.path.rpartition("/")
    root = parent + "/" if parent else ""
    rows = io.StringIO(newline="")
    record = csv.writer(rows, lineterminator="\n")
    with ZipFile(destination, "x") as output:
        for name, expected in sorted(lib.payload.items()):
            member = index.files[root + name]
            # Fixed epoch, permissions and stored bytes make the result independent of the host.
            info = ZipInfo(name)
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            info.file_size = member.file_size
            with index.archive.open(member) as src, output.open(info, "w") as dst:
                digest, actual, _ = stream_digest(src, copy=dst)
            if actual != expected:
                raise ValueError(f"Archive contents changed while reconstructing {lib.wheel}.")
            encoded = base64.urlsafe_b64encode(digest).decode().rstrip("=")
            record.writerow((name, "sha256=" + encoded, member.file_size))
        name = metadata + "/RECORD"
        record.writerow((name, "", ""))
        info = ZipInfo(name)
        info.create_system = 3
        info.external_attr = 0o100644 << 16
        output.writestr(info, rows.getvalue().encode())


def prepare_wheels(plan, archive, target, scratch):
    wheels = {}
    with archive.open("rb") as file:
        if stream_digest(file)[1] != plan["archive"].get("sha256"):
            raise ValueError("Archive SHA-256 differs from the ready plan.")
        file.seek(0)
        with ZipFile(file) as zipped:
            check_archive_platform(zipped, plan["source"].get("archive_selection"))
            index, libraries, issues, dependencies = assess_archive(zipped, target, plan.get("library_scope", "cluster"))
            reports = [lib.report() for lib in libraries]
            counts = {action: sum(lib.action == action for lib in libraries) for action in ACTIONS}
            if issues or reports != plan["libraries"] or counts != plan["summary"]:
                raise ValueError("The ready plan's library decisions differ from the verified archive.")
            for lib in libraries:
                if lib.runtime_match and not lib.installer_action:
                    continue
                path = scratch / lib.wheel  # Verified wheel basename from archive metadata.
                action = lib.installer_action or lib.action
                if action == "reconstruct":
                    reconstruct(index, lib, path)
                    digest = file_hash(path)
                elif lib.kind == "wheel" and action == "reuse":
                    with zipped.open(index.files[lib.path]) as src, path.open("xb") as dst:
                        digest = stream_digest(src, copy=dst)[1]
                    if digest != lib.sha256:
                        raise ValueError(f"Archive contents changed while copying {lib.wheel}.")
                else:
                    raise ValueError(f"Cannot deploy {lib.name} with decision {lib.action}.")
                wheels[canonicalize_name(lib.name)] = Artifact(path, lib.wheel, digest)
    return wheels, {name: deps for name, deps in dependencies.items() if name in wheels}


def prepare_script(opts, source, scratch, *, require_source_archive=False):
    pin = source.get("script")
    if not isinstance(pin, dict) or not re.fullmatch(r"[0-9a-f]{64}", str(pin.get("sha256", ""))):
        raise ValueError("Rerun plan with --script to pin the original Python entry point before deployment.")
    launch = source.get("launch", {})
    if not isinstance(launch, dict):
        raise ValueError("Invalid source launch settings.")
    if launch.get("issue"):
        raise ValueError(launch["issue"])
    uri = source.get("file_uri")
    args = []
    check_archive = require_source_archive or source.get("archive_selection")
    if opts.source or check_archive or launch.get("arguments_sha256") != digest_json([]):
        if not opts.source and not source.get("id"):
            raise ValueError("Supply the original Data Flow --source JSON to recover its ordered arguments.")
        data = read_resource(opts, source["kind"], opts.source, source.get("id"))
        if source.get("id") and data.get("id") != source["id"]:
            raise ValueError("Source resource ID differs from the plan.")
        if source["kind"] == "run" and source.get("application_id") != data.get("applicationid"):
            raise ValueError("Source run's application ID differs from the plan.")
        if check_archive and not matches_archive(source, data):
            raise ValueError("The source dependency archive differs from the plan or its architecture selection.")
        if ("spark_configuration" in source
                and configured_time_zone(data) != source["spark_configuration"].get(SESSION_TIME_ZONE)):
            raise ValueError(f"The source {SESSION_TIME_ZONE} changed since planning.")
        actual_uri, args = launch_arguments(data)
        if uri and uri != actual_uri:
            raise ValueError("The source entry point differs from the plan.")
        uri = actual_uri
    if launch and launch != {"arguments_sha256": digest_json(args), "argument_count": len(args)}:
        raise ValueError("Source arguments have changed since planning.")
    name = PurePosixPath(unquote(urlsplit(uri).path)).name if uri else pin.get("filename")
    name = entry_name(name or (opts.script and opts.script.name))
    path = scratch / "entry-script"
    if opts.script:
        with opts.script.open("rb") as src, path.open("xb") as dst:
            digest = stream_digest(src, copy=dst)[1]
    else:
        download_object(opts, uri, path, "--script")
        digest = file_hash(path)
    if digest != pin["sha256"]:
        raise ValueError("Original Python script SHA-256 differs from the plan.")
    return Artifact(path, name, digest), args
