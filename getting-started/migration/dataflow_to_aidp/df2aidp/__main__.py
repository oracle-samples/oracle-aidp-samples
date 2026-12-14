import argparse
import json
import subprocess
import sys
import tempfile
import zlib
from pathlib import Path
from zipfile import BadZipFile

import yaml

from .apply import apply_plan, deployment_config
from .artifacts import entry_name, file_hash
from .plan import build_plan, text_report
from .source import archive_path, submission, validate_deployment_archive
from .target import Target
from .verify import text_report as verification_report, verify_plan


def write_plan(directory, content, inputs):
    destination = directory / "plan.json"
    if any(path and Path(path).resolve() == destination.resolve() for path in inputs):
        raise ValueError("Choose an output directory that does not overwrite an input.")
    directory.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=directory, mode="w", encoding="utf-8", delete=False) as file:
        temporary = Path(file.name)
        try:
            file.write(content + "\n")
            file.close()
            temporary.replace(destination)
        finally:
            temporary.unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="df2aidp")
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan", help="Assess archived Python libraries and flag the Data Flow session time zone")
    for kind in ("application", "run"):
        group = plan.add_mutually_exclusive_group()
        group.add_argument("--" + kind, type=Path, metavar="JSON", help=f"Data Flow {kind} export")
        group.add_argument("--" + kind + "-id", metavar="OCID", help=f"Read the {kind} with the OCI CLI")
    plan.add_argument("--archive", type=Path, metavar="ZIP", help="Local copy of the archive to assess (default: fetch its object URI)")
    plan.add_argument("--deployment-archive-uri", metavar="OCI_URI",
                      help="Assess a prepared replacement ZIP and retain the Data Flow archive URI for verification")
    plan.add_argument("--script", type=Path, metavar="PY", help="Pin the SHA-256 of the original Python entry script")
    plan.add_argument("--target", type=Path, help="YAML or JSON runtime profile (default: Linux CPython 3.11.0, portable tags)")
    plan.add_argument("--library-scope", choices=["cluster", "notebook"], default="cluster",
                      help="Use a Python task with cluster libraries or a Notebook task with session-scoped wheels")
    plan.add_argument("--profile", help="OCI CLI profile for remote reads")
    plan.add_argument("--region", help="OCI region for remote reads")
    plan.add_argument("--format", choices=["text", "json"], default="text", help="stdout format")
    plan.add_argument("--out", type=Path, metavar="DIR", help="Also write DIR/plan.json")
    apply = commands.add_parser("apply", help="Deploy the planned libraries and create an unscheduled Python or Notebook task")
    apply.add_argument("plan", metavar="PLAN", type=Path, help="Ready plan.json produced by df2aidp plan")
    apply.add_argument("--archive", type=Path, metavar="ZIP", help="Local planned ZIP (default: fetch its recorded object URI)")
    apply.add_argument("--script", type=Path, metavar="PY", help="Original Python entry point (default: fetch fileUri)")
    apply.add_argument("--source", type=Path, metavar="JSON", help="Original run or application export for arguments (default: OCI lookup)")
    apply.add_argument("--target", type=Path, help="Target profile when deployment identifiers are absent from the plan")
    apply.add_argument("--profile", help="OCI configuration profile")
    apply.add_argument("--region", help="OCI region (default: deployment or profile region)")
    apply.add_argument("--timeout", type=int, default=1200, metavar="SECONDS", help="Cluster readiness and installation wait budget")
    apply.add_argument("--allow-restart", action="store_true", help="Allow a required restart for a cluster-scoped installation")
    apply.add_argument("--state-dir", type=Path, help="Journal directory (default: .df2aidp beside the plan)")
    apply.add_argument("--format", choices=["text", "json"], default="text", help="stdout format")
    verify = commands.add_parser("verify", help="Check distributed imports, Spark session settings and output parity")
    verify.add_argument("plan", type=Path, metavar="PLAN", help="Plan used by a completed apply")
    verify.add_argument("--case", required=True, type=Path, metavar="YAML",
                        help="Output bindings, test destinations, imports and optional check_session_time_zone")
    reference = verify.add_mutually_exclusive_group()
    reference.add_argument("--reference-run", "--run", type=Path, metavar="JSON", help="Successful Data Flow run export")
    reference.add_argument("--reference-run-id", "--run-id", metavar="OCID", help="Read the reference run using the OCI CLI")
    verify.add_argument("--target", type=Path, help="Same deployment profile used by apply")
    verify.add_argument("--state-dir", type=Path, help="Apply journal directory (default: .df2aidp beside the plan)")
    verify.add_argument("--profile", help="OCI configuration profile")
    verify.add_argument("--region", help="OCI region used by apply")
    verify.add_argument("--attempt", default="default", metavar="LABEL", help="A new label starts a fresh verification run")
    verify.add_argument("--timeout", type=int, default=1800, metavar="SECONDS", help="Wait budget for AIDP readiness and completion")
    verify.add_argument("--format", choices=["text", "json"], default="text", help="stdout format")
    opts = parser.parse_args(argv)
    try:
        if opts.command == "verify":
            result = verify_plan(opts)
            print(json.dumps(result, indent=2, sort_keys=True) if opts.format == "json" else verification_report(result))
            return {"passed": 0, "failed": 1, "inconclusive": 2}[result["status"]]
        if opts.command == "apply":
            result = apply_plan(opts)
            if opts.format == "json":
                print(json.dumps(result, indent=2, sort_keys=True))
            else:
                print(f"Unscheduled job {result['job_name']} ({result['job_key']}) on cluster {result['cluster_key']}")
                if result.get("library_scope") == "notebook":
                    print(f"Notebook: {result['notebook']}\nWheels staged for notebook installation: {len(result['staged_wheels'])}")
                    for key, value in result["spark_configuration"].items():
                        print(f"Notebook Spark setting {key} = {value}")
                else:
                    print(f"Installed wheels: {len(result['installed'])}")
                print(f"Python script: {result['script']}\nJournal: {result['journal']}")
            return 0
        config = yaml.safe_load(opts.target.read_text(encoding="utf-8")) if opts.target else {}
        target = Target.from_config(config)
        source, unsupported, findings = submission(opts, target)
        if opts.script:
            source["script"] = {"filename": entry_name(opts.script.name), "sha256": file_hash(opts.script)}
        with tempfile.TemporaryDirectory(prefix="df2aidp-") as scratch:
            unresolved = "archive_selection" in source and not source["archive_uri"]
            uri = opts.deployment_archive_uri or source.get("archive_uri")
            if opts.deployment_archive_uri is not None and not unsupported and not unresolved:
                validate_deployment_archive(opts.deployment_archive_uri, source)
            path = None if unsupported or unresolved else archive_path(opts, uri, Path(scratch))
            report = build_plan(source, target, path, unsupported, findings, opts.library_scope)
            if "deployment" in config:
                report["deployment"] = deployment_config(config["deployment"])
            if report["archive"] is not None:
                report["archive"]["input"] = "local_file" if opts.archive else "object_storage"
                if opts.deployment_archive_uri is not None:
                    report["archive"]["deployment_uri"] = opts.deployment_archive_uri
                if opts.archive:
                    report["archive"]["filename"] = path.name
        content = json.dumps(report, indent=2, sort_keys=True)
        if opts.out:
            write_plan(opts.out, content, [opts.application, opts.run, opts.target, opts.archive, opts.script])
        print(content if opts.format == "json" else text_report(report))
        return 0 if report["status"] == "ready" else 1
    except (ValueError, OSError, EOFError, BadZipFile, zlib.error, NotImplementedError,
            subprocess.TimeoutExpired, yaml.YAMLError) as exc:
        print(f"df2aidp: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
