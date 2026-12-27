import base64
import csv
import hashlib
import io
import json
import os
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import unquote
from zipfile import ZipFile

from test_plan import PROJECT, SITE, distribution, zip_bytes

sys.path.insert(0, str(PROJECT))
from wheel_fixture import dates_wheel
from df2aidp import aidp, notebook
from df2aidp.__main__ import main
from df2aidp.apply import cluster_lock
from df2aidp.source import SESSION_TIME_ZONE


class Response:
    def __init__(self, body=None, status=200, headers=None):
        self.body = body
        self.status_code = status
        self.headers = headers or {}

    def close(self):
        pass

    def json(self):
        return self.body

    def iter_content(self, chunk_size):
        yield self.body


class SigningProfileTest(unittest.TestCase):
    def test_missing_region_reports_how_to_supply_it(self):
        with patch.dict(sys.modules, {"oci": object(), "requests": object()}), \
                patch.dict(os.environ, {"OCI_CLI_REGION": ""}), \
                patch.object(aidp, "signing_profile", return_value=({}, object())):
            with self.assertRaisesRegex(ValueError, "Set --region"):
                aidp.connect({}, "sample")


class Workspace:
    """Exercise the production adapter at the HTTP boundary, including ambiguous writes."""

    base = "https://aidp.example/20260430/aiDataPlatforms/instance/workspaces/ws"

    def __init__(self):
        self.objects = {"/Workspace/Shared/migrations": ("FOLDER", b"")}
        self.rows = {}
        self.jobs = {}
        self.writes = []
        self.fail_after = None
        self.install_status = "INSTALLED"
        self.spark = "3.5"

    def close(self):
        pass

    def request(self, method, url, **opts):
        assert url.startswith(self.base + "/") and opts["allow_redirects"] is False
        path = url[len(self.base):]
        if method == "GET":
            if path == "/clusters/cluster":
                return Response({"key": "cluster", "state": "ACTIVE", "clusterRuntimeConfig": {"sparkVersion": self.spark}})
            if path.startswith("/objects/"):
                name = unquote(path.split("/objects/")[1])
                if name not in self.objects:
                    return Response(status=404)
                kind, data = self.objects[name]
                return Response(data, headers={"type": kind})
            if path == "/clusters/cluster/libraries":
                page = opts["params"].get("page")
                rows = list(self.rows.values())
                if not page and rows:
                    return Response({"items": []}, headers={"opc-next-page": "second"})
                return Response({"items": rows})
            if path == "/jobs":
                return Response({"items": list(self.jobs.values())})
            if path.startswith("/jobs/"):
                return Response(self.jobs[path.rsplit("/", 1)[1]])
        elif method == "POST" and path == "/objects":
            headers = opts["headers"]
            assert headers["is-overwrite"] == "false" and headers["is-upload-file-base64-encoded"] == "false"
            name, kind = headers["path"], headers["type"]
            assert name.rpartition("/")[0] in self.objects
            if name in self.objects:
                return Response(status=409)
            stored_kind = "NOTEBOOK" if kind == "FILE" and name.endswith(".ipynb") else kind
            self.objects[name] = stored_kind, opts["data"].read() if kind == "FILE" else b""
        elif method == "PATCH" and path == "/clusters/cluster/libraries":
            for item in opts["json"]["items"]:
                assert item["operation"] == "INSTALL" and item["type"] == "WORKSPACE_FILE"
                assert item["path"] in self.objects
                assert item["path"] not in self.rows, "duplicate library registration"
                self.rows[item["path"]] = {**item, "status": self.install_status}
        elif method == "POST" and path == "/clusters/cluster/actions/restart":
            assert opts["headers"]["opc-retry-token"]
            for row in self.rows.values():
                row["status"] = "INSTALLED"
            self.install_status = "INSTALLED"
        elif method == "POST" and path == "/jobs":
            assert opts["headers"]["opc-retry-token"] and not self.jobs
            assert all(row["status"] == "INSTALLED" for row in self.rows.values())
            assert "schedule" not in opts["json"] and "continuous" not in opts["json"]
            self.jobs["job-1"] = {**opts["json"], "key": "job-1"}
        else:
            raise AssertionError(f"Unexpected request {method} {path}")
        self.writes.append((method, path))
        if self.fail_after == path:
            self.fail_after = None
            raise OSError("simulated lost response")
        if path == "/jobs":
            return Response(self.jobs["job-1"], status=201)
        return Response(status=202, headers={"aidp-async-operation-key": "operation-1"})


class ApplyTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        temporary_root = patch("tempfile.tempdir", str(self.root))
        temporary_root.start()
        self.addCleanup(temporary_root.stop)
        self.target = self.root / "target.json"
        self.target.write_text(json.dumps({
            "provided_packages": {"six": "1.16.0"},
            "deployment": {"instance_id": "instance", "workspace_key": "ws", "cluster_key": "cluster",
                           "workspace_folder": "/Workspace/Shared/migrations", "spark_version": "3.5"}}))
        self.source = self.root / "source.json"
        self.source_data = {"id": "run", "applicationId": "app", "language": "PYTHON",
                            "fileUri": "oci://bucket@ns/jobs/original.py", "archiveUri": "oci://bucket@ns/release.zip",
                            "arguments": ["--month", "${month}", "--value", "", "--value", "a b", "c\"d"],
                            "parameters": [{"name": "month", "value": "private-value"}]}
        self.source.write_text(json.dumps(self.source_data))
        self.script = self.root / "original.py"
        self.script.write_bytes(b"# -*- coding: utf-8 -*-\r\nraise RuntimeError('never execute during apply')\r\n")
        (self.root / "source-wheels").mkdir()
        self.dates = dates_wheel(self.root / "source-wheels")
        with ZipFile(self.dates) as original:
            files = {SITE + name: original.read(name) for name in original.namelist()}
            record = SITE + next(name for name in original.namelist() if name.endswith(".dist-info/RECORD"))
        # These records include an explicit runtime provider and an original wheel depending on sampledates.
        _, six = distribution("six", "1.16.0")
        files.update({SITE + p: b for p, b in six.items()})
        self.intact, contents = distribution("analytics", requires=("sampledates>=2",))
        self.intact_bytes = zip_bytes(contents)
        files["python/lib/user/" + self.intact] = self.intact_bytes
        # pip's installed RECORD can also list local provenance, installer metadata and bytecode.
        metadata = record[len(SITE):].rsplit("/", 1)[0]
        installed_only = {metadata + "/INSTALLER": b"pip\n", metadata + "/REQUESTED": b"",
                          metadata + "/direct_url.json": b'{"url":"file:///original-builder"}',
                          "sampledates/__pycache__/calendar.cpython-311.pyc": b"bytecode"}
        for relative, data in installed_only.items():
            files[SITE + relative] = data
            files[record] += (relative + ",,\n").encode()
        self.archive = self.root / "archive.zip"
        self.archive.write_bytes(zip_bytes(files))
        self.plan = self.root / "plan.json"
        self.workspace = Workspace()
        self.client = aidp.Workbench(self.workspace, "https://aidp.example", {"instance_id": "instance",
                                     "workspace_key": "ws", "cluster_key": "cluster"})
        connector = patch("df2aidp.apply.aidp.connect", return_value=self.client)
        self.connect = connector.start()
        self.addCleanup(connector.stop)
        sleeping = patch("df2aidp.apply.time.sleep", return_value=None)
        sleeping.start()
        self.addCleanup(sleeping.stop)
        self.build_plan()

    def command(self, *args, code=0):
        output, error = io.StringIO(), io.StringIO()
        with redirect_stdout(output), redirect_stderr(error):
            status = main(list(map(str, args)))
        self.assertEqual(status, code, output.getvalue() + error.getvalue())
        return json.loads(output.getvalue()) if code == 0 else error.getvalue()

    def build_plan(self, *args):
        return self.command("plan", "--run", self.source, "--target", self.target, "--archive", self.archive,
                            "--script", self.script, "--out", self.root, "--format", "json", *args)

    def apply(self, *args, code=0):
        return self.command("apply", self.plan, "--archive", self.archive, "--script", self.script,
                            "--source", self.source, "--format", "json", *args, code=code)

    def test_apply_binds_local_archive_and_effective_run_to_the_selected_branch(self):
        amd, arm = "oci://bucket@ns/archive_amd64.zip", "oci://bucket@ns/archive_arm64.zip"
        app = self.root / "app.json"
        app.write_text(json.dumps({"id": "app", "language": "PYTHON", "archiveUri": arm + "," + amd}))
        self.target.write_text(json.dumps({**json.loads(self.target.read_text()), "platform_machine": "x86_64"}))
        with ZipFile(self.archive, "a") as archive:
            archive.writestr("version.txt", "build_platform=linux/amd64\n")
        self.source.write_text(json.dumps({**self.source_data, "archiveUri": amd}))
        plan = self.build_plan("--application", app)
        self.assertEqual(plan["source"]["archive_selection"]["architecture"], "amd64")
        self.source.write_text(json.dumps({**self.source_data, "archiveUri": arm}))
        self.assertIn("architecture selection", self.apply(code=2))
        self.connect.assert_not_called()
        self.source.write_text(json.dumps({**self.source_data, "archiveUri": amd}))
        self.assertEqual(self.apply()["status"], "applied")

    def test_prepared_archive_is_fetched_for_apply_and_reference_keeps_its_original_uri(self):
        from types import SimpleNamespace
        from df2aidp.parity import reference_run

        replacement = "oci://target@ns/staged/workload.zip"
        plan = self.build_plan("--deployment-archive-uri", replacement)
        self.assertEqual(plan["archive"]["deployment_uri"], replacement)
        self.assertEqual(plan["source"]["archive_uri"], self.source_data["archiveUri"])
        source_run = {**self.source_data, "lifecycleState": "SUCCEEDED"}
        self.source.write_text(json.dumps({**source_run, "archiveUri": replacement}))
        self.assertIn("source dependency archive", self.apply(code=2))
        options = SimpleNamespace(reference_run=self.source, reference_run_id=None)
        with self.assertRaisesRegex(ValueError, "dependency archive"):
            reference_run(options, plan["source"])
        self.source.write_text(json.dumps(source_run))
        self.assertEqual(reference_run(options, plan["source"])[0]["id"], self.source_data["id"])
        with patch("df2aidp.source.download_object", return_value=self.archive) as fetch:
            result = self.command("apply", self.plan, "--script", self.script, "--source", self.source,
                                  "--format", "json")
        self.assertEqual(fetch.call_args.args[1], replacement)
        self.assertEqual(result["status"], "applied")

    def test_configured_notebook_pins_the_new_bootstrap_and_reapplies_idempotently(self):
        zone = "America/Los_Angeles"
        self.source.write_text(json.dumps({**self.source_data, "configuration": {SESSION_TIME_ZONE: zone}}))
        plan = self.build_plan("--library-scope", "notebook")
        self.assertNotEqual(plan["notebook_recipe_sha256"], notebook.recipe_digest())
        self.plan.write_text(json.dumps({**plan, "notebook_recipe_sha256": notebook.recipe_digest()}))
        self.assertIn("fresh notebook plan", self.apply(code=2))
        self.assertEqual(self.workspace.writes, [])
        self.plan.write_text(json.dumps(plan))
        applied = self.apply()
        writes = list(self.workspace.writes)
        self.assertEqual(self.apply(), applied)
        self.assertEqual(self.workspace.writes, writes)
        self.assertEqual(applied["spark_configuration"], {SESSION_TIME_ZONE: zone})
        cells = json.loads(self.workspace.objects[applied["notebook"]][1])["cells"]
        self.assertEqual([c["id"] for c in cells], ["libraries", "run-pinned", "spark-session", "arguments", "application"])
        self.assertIn(repr(zone), "".join(cells[2]["source"]))

    def test_notebook_apply_stages_wheels_and_reconciles_without_cluster_installs(self):
        self.build_plan("--library-scope", "notebook")
        with patch.object(self.client, "libraries", side_effect=AssertionError("cluster library operation")):
            applied = self.apply("--allow-restart")
            writes = list(self.workspace.writes)
            self.assertEqual(self.apply(), applied)
        self.assertEqual(writes, self.workspace.writes)
        self.assertFalse(any(path.endswith(("/libraries", "/actions/restart")) for _, path in writes))
        self.assertEqual(applied["installed"], {})
        self.assertEqual(set(applied["staged_wheels"]), {"analytics", "sampledates", "six"})
        self.assertEqual(applied["notebook_installer_dependencies"], {"six": "reconstruct"})
        self.assertEqual(applied["runtime_provided"]["six"], "1.16.0")
        self.assertFalse(self.workspace.rows)
        task, = self.workspace.jobs[applied["job_key"]]["tasks"]
        self.assertEqual((task["type"], task["notebookPath"]), ("NOTEBOOK_TASK", applied["notebook"]))
        self.assertNotIn("filePath", task)
        cells = json.loads(self.workspace.objects[applied["notebook"]][1])["cells"]
        self.assertEqual([c["id"] for c in cells], ["libraries", "run-pinned", "arguments", "application"])
        lock = str(PurePosixPath(applied["notebook"]).with_name("requirements.txt"))
        self.assertEqual("".join(cells[0]["source"]), "%pip install -r " + lock)
        expected = ["--no-index", "--require-hashes"]
        for _, path in sorted(applied["staged_wheels"].items()):
            digest = hashlib.sha256(self.workspace.objects[path][1]).hexdigest()
            expected.append(f"{PurePosixPath(path).as_uri()} --hash=sha256:{digest}")
        self.assertEqual(self.workspace.objects[lock][1].decode().splitlines(), expected)

    def test_installable_wheel_and_unscheduled_job(self):
        self.assertNotIn("private-value", self.plan.read_text())
        result = self.apply()
        self.assertEqual(result["status"], "applied")
        self.assertEqual(list(self.workspace.rows), [result["installed"][k] for k in ("sampledates", "analytics")])
        objects = self.workspace.objects
        self.assertEqual(objects[result["script"]][1], self.script.read_bytes())
        self.assertEqual(objects[result["installed"]["analytics"]][1], self.intact_bytes)
        build = self.root / self.dates.name
        build.write_bytes(objects[result["installed"]["sampledates"]][1])
        with ZipFile(build) as wheel, ZipFile(self.dates) as original:
            self.assertEqual(set(wheel.namelist()), set(original.namelist()))
            record = next(p for p in wheel.namelist() if p.endswith(".dist-info/RECORD"))
            for name, checksum, size in csv.reader(io.StringIO(wheel.read(record).decode())):
                if name == record:
                    self.assertEqual((checksum, size), ("", ""))
                    continue
                data = wheel.read(name)
                self.assertEqual(data, original.read(name))
                digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip("=")
                self.assertEqual((checksum, size), ("sha256=" + digest, str(len(data))))
        install = subprocess.run([sys.executable, "-m", "pip", "--isolated", "--disable-pip-version-check", "install",
                                  "--no-index", "--no-deps", "--target", str(self.root / "installed"), str(build)],
                                 capture_output=True, text=True)
        self.assertEqual(install.returncode, 0, install.stderr)
        self.assertTrue((self.root / "installed/sampledates/calendar.py").is_file())
        job = self.workspace.jobs[result["job_key"]]
        task = job["tasks"][0]
        self.assertEqual(task["type"], "PYTHON_TASK")
        self.assertEqual(task["cluster"], {"clusterKey": "cluster"})
        self.assertEqual(json.loads(task["commandLineArguments"]),
                         [result["script"], "--month", "private-value", "--value", "", "--value", "a b", 'c"d'])
        journal = Path(result["journal"]).read_text()
        self.assertNotIn("private-value", journal)
        self.assertEqual(json.loads(journal)["wheels"]["sampledates"], hashlib.sha256(build.read_bytes()).hexdigest())
        writes = list(self.workspace.writes)
        self.assertEqual(self.apply(), result)
        self.assertEqual(writes, self.workspace.writes)

    def test_rejects_modified_archive_plan_script_and_arguments_before_writing(self):
        plan = self.plan.read_text()
        for edit in ("status", "library", "runtime", "summary"):
            obj = json.loads(plan)
            if edit == "status":
                obj["status"] = "needs_input"
            if edit == "library":
                obj["libraries"][0]["wheel"] = "../x.whl"
            if edit == "runtime":
                obj["libraries"] = []
            if edit == "summary":
                obj["summary"]["review"] = 1
            self.plan.write_text(json.dumps(obj))
            self.apply(code=2)
        self.plan.write_text(plan)
        self.source.write_text(json.dumps({**self.source_data, "arguments": []}))
        self.assertIn("arguments", self.apply(code=2))
        self.source.write_text(json.dumps(self.source_data))
        original_script = self.script.read_bytes()
        self.script.write_bytes(b"changed")
        self.assertIn("script SHA-256", self.apply(code=2))
        self.script.write_bytes(original_script)
        self.archive.write_bytes(b"changed")
        self.assertIn("Archive SHA-256", self.apply(code=2))
        self.connect.assert_not_called()

    def test_unpinned_legacy_plan_requires_replanning_before_cloud_access(self):
        plan = json.loads(self.plan.read_text())
        del plan["source"]["script"]
        self.plan.write_text(json.dumps(plan))
        self.assertIn("Rerun plan with --script", self.apply(code=2))
        self.connect.assert_not_called()

    def test_recovers_unknown_install_and_create_outcomes(self):
        self.workspace.fail_after = "/clusters/cluster/libraries"
        self.assertIn("lost response", self.apply(code=2))
        self.assertFalse(self.workspace.jobs)
        self.workspace.fail_after = "/jobs"
        self.assertIn("lost response", self.apply(code=2))
        writes = len(self.workspace.writes)
        self.assertEqual(self.apply()["job_key"], "job-1")
        self.assertEqual(len(self.workspace.writes), writes)

    def test_restart_gates_creation_and_runs_only_when_enabled(self):
        self.workspace.install_status = "INSTALL_ON_RESTART"
        self.assertIn("requires a cluster restart", self.apply(code=2))
        self.assertFalse(self.workspace.jobs)
        self.apply("--allow-restart")
        self.assertEqual(self.workspace.writes.count(("POST", "/clusters/cluster/actions/restart")), 1)

    def test_install_failure_and_existing_job_drift(self):
        self.workspace.install_status = "FAILED"
        self.assertIn("FAILED", self.apply(code=2))
        self.assertFalse(self.workspace.jobs)
        self.workspace.install_status = "INSTALLED"
        for row in self.workspace.rows.values():
            row["status"] = "INSTALLED"
        self.apply()
        self.workspace.jobs["job-1"]["schedule"] = {"pauseStatus": "UNPAUSED"}
        writes = len(self.workspace.writes)
        self.assertIn("unscheduled", self.apply(code=2))
        self.assertEqual(len(self.workspace.writes), writes)

    def test_reinstalls_a_removed_wheel_and_reuses_the_job(self):
        result = self.apply()
        path = result["installed"]["analytics"]
        self.workspace.rows.pop(path)
        writes = len(self.workspace.writes)
        self.assertEqual(self.apply()["job_key"], result["job_key"])
        self.assertEqual(self.workspace.writes[writes:], [("PATCH", "/clusters/cluster/libraries")])
        self.assertEqual(self.workspace.rows[path]["status"], "INSTALLED")

    def test_concurrent_applies_with_separate_journals_share_the_cluster_lock(self):
        destination = json.loads(self.target.read_text())["deployment"]
        with cluster_lock(destination):
            self.assertIn("cluster lock", self.apply("--state-dir", self.root / "other", code=2))
            self.connect.assert_not_called()

    def test_notebook_attempts_can_share_compute_and_exclude_duplicate_attempts_or_cluster_changes(self):
        destination = json.loads(self.target.read_text())["deployment"]
        with cluster_lock(destination, notebook_attempt="first"), cluster_lock(destination, notebook_attempt="second"):
            with self.assertRaisesRegex(ValueError, "verification attempt lock"), cluster_lock(destination, notebook_attempt="first"):
                self.fail("A second caller acquired the same attempt")
            with self.assertRaisesRegex(ValueError, "cluster lock"), cluster_lock(destination):
                self.fail("A writer acquired the active cluster")
        with cluster_lock(destination):
            with self.assertRaisesRegex(ValueError, "cluster lock"), cluster_lock(destination, notebook_attempt="first"):
                self.fail("A notebook reader acquired the cluster during a write")
        with cluster_lock(destination, notebook_attempt="first"):
            pass

    def test_waits_for_job_readback_after_creation(self):
        original = self.client.get_job
        responses = [aidp.ServiceError(404, "GET job", "req"), {"tasks": []}]

        def get_job(key):
            if responses:
                response = responses.pop(0)
                if isinstance(response, Exception):
                    raise response
                return response
            return original(key)

        with patch.object(self.client, "get_job", side_effect=get_job):
            self.assertEqual(self.apply()["job_key"], "job-1")
        self.assertFalse(responses)

    def test_target_runtime_conflicts_and_changed_upload(self):
        self.workspace.spark = "different"
        self.assertIn("Spark version", self.apply(code=2))
        self.workspace.spark = "3.5"
        self.workspace.rows["old"] = {"type": "PYPI", "pythonPackage": "analytics==0.1", "status": "INSTALLED"}
        self.assertIn("conflicting", self.apply(code=2))
        self.assertEqual(self.workspace.writes, [])
        self.workspace.rows.clear()
        result = self.apply()
        path = result["installed"]["analytics"]
        self.workspace.objects[path] = ("FILE", b"different")
        self.assertIn("different type or SHA-256", self.apply(code=2))

    def test_old_plan_remote_inputs_and_execute_arguments(self):
        data = {**self.source_data, "execute": 'oci://bucket@ns/jobs/original.py --x "a b" ""'}
        plan = json.loads(self.plan.read_text())
        del plan["deployment"], plan["source"]["launch"]
        self.plan.write_text(json.dumps(plan))
        calls = []

        def oci_read(options, cmd):
            calls.append(cmd)
            if cmd[:3] == ["data-flow", "run", "get"]:
                return json.dumps({"data": data}).encode()
            self.assertEqual(cmd[:3], ["os", "object", "get"])
            name = cmd[cmd.index("--name") + 1]
            local = {"release.zip": self.archive, "jobs/original.py": self.script}[name]
            Path(cmd[cmd.index("--file") + 1]).write_bytes(local.read_bytes())

        with patch("df2aidp.source.oci_read", side_effect=oci_read):
            result = self.command("apply", self.plan, "--target", self.target, "--format", "json")
        self.assertEqual(len(calls), 3)
        task = self.workspace.jobs[result["job_key"]]["tasks"][0]
        self.assertEqual(json.loads(task["commandLineArguments"])[1:], ["--x", "a b", ""])

    def test_plan_and_archive_only_with_a_runtime_provider(self):
        self.source.write_text(json.dumps({**self.source_data, "arguments": []}))
        name, files = distribution("six", "1.16.0")
        self.archive.write_bytes(zip_bytes({name: zip_bytes(files)}))
        self.build_plan()
        self.workspace.rows["six"] = {"type": "PYPI", "pythonPackage": "six==1.16.0", "status": "INSTALLED"}

        def download(options, cmd):
            self.assertEqual(cmd[:3], ["os", "object", "get"])
            self.assertEqual(cmd[cmd.index("--name") + 1], "jobs/original.py")
            Path(cmd[cmd.index("--file") + 1]).write_bytes(self.script.read_bytes())

        with patch("df2aidp.source.oci_read", side_effect=download) as read:
            result = self.command("apply", self.plan, "--archive", self.archive, "--format", "json")
        read.assert_called_once()
        self.assertEqual(result["installed"], {})
        self.assertEqual(self.workspace.jobs["job-1"]["tasks"][0]["commandLineArguments"], json.dumps([result["script"]]))
        self.assertFalse(any(method == "PATCH" for method, _ in self.workspace.writes))

    def test_pending_install_times_out_without_creating_job(self):
        self.workspace.install_status = "INSTALLING"
        with patch("df2aidp.apply.time.monotonic", side_effect=[10, 12]):
            self.assertIn("Timed out", self.apply("--timeout", "1", code=2))
        self.assertFalse(self.workspace.jobs)
