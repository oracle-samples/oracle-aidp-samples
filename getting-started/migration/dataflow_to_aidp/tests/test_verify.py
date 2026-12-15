import ast
import base64
import gzip
import hashlib
import io
import json
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path, PurePosixPath
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from packaging.markers import default_environment

from test_apply import Response, Workspace
from test_plan import PROJECT, distribution, zip_bytes

sys.path.insert(0, str(PROJECT))
from df2aidp import aidp, notebook
from df2aidp.__main__ import main
from df2aidp.artifacts import file_hash
from df2aidp.parity import output_bindings
from df2aidp.source import SESSION_TIME_ZONE
from df2aidp.spark_conf import MARKER, zone_from_response
from df2aidp.verify_runtime import evidence_line, node_imports, notebook_wheel_origin


class Workflows(Workspace):
    def __init__(self):
        super().__init__()
        self.runs = {}
        self.run_requests = []
        self.condition = "match"
        self.workload_stdout = MARKER + "UTC\n"

    def config(self, job):
        task = self.jobs[job]["tasks"][0]
        if task["type"] == "NOTEBOOK_TASK":
            cells = json.loads(self.objects[task["notebookPath"]][1])["cells"]
            probe = next(c for c in cells if c["id"] == "probe")
            assignments = [s for s in ast.parse("".join(probe["source"])).body if isinstance(s, ast.Assign)]
            statement = next(s for s in assignments if isinstance(s.targets[0], ast.Name) and s.targets[0].id == "_df_config")
            return json.loads(ast.literal_eval(statement.value.args[0]))
        argv = json.loads(task["commandLineArguments"])
        return json.loads(base64.urlsafe_b64decode(argv[-1]))

    def phase_proof(self, job, phase):
        config = self.config(job)
        outputs = config["outputs"]
        value = {"phase": phase, "attempt": config["attempt"], "passed": True}
        if phase == "probe":
            if config.get("check_session_time_zone"):
                value["session_time_zone"] = "UTC"
            packages = {k: {"passed": True, "version": v["version"], "modules": v["modules"] or [k],
                            "metadata_available": True, "requires_python": ">=3.9", "dependencies": {},
                            "compatible_tag": "py3-none-any"} for k, v in config["packages"].items()}
            root = "/aidp/libraries/notebook-libraries/test-session"
            for name, spec in config["packages"].items():
                if "wheel_sha256" in spec:
                    location = root + "/lib/python3.11/site-packages"
                    packages[name].update(distribution_path=location, notebook_root=root, installed_wheel_sha256=spec["wheel_sha256"],
                                          import_paths={m: [location + "/" + m + ".py"] for m in packages[name]["modules"]})
            if self.condition == "global_copy":
                packages["orders-lib"].update(distribution_path="/aidp/libraries/python/amd", installed_wheel_sha256=None)
            observed = {**config["environment"], "python_full_version": "3.11.18"}
            node = {"passed": True, "packages": packages, "environment": observed, "environment_mismatches": {}}
            value.update(driver=node, executors={"1": node, "2": node}, expected_executors=["1", "2"],
                         missing_executors=[], sinks={o["name"]: "ready" for o in outputs},
                         inputs={str(i["argument_index"]): True for i in config["inputs"]})
            if self.condition == "import_failed":
                value.update(passed=False, executors={"1": node}, missing_executors=["2"])
            if self.condition == "missing_worker":
                value["executors"].pop("2")
            if self.condition == "wrong_worker_environment":
                value["executors"]["2"] = {**node, "environment": {**observed, "platform_system": "Darwin"}}
            if self.condition == "wrong_wheel_tag":
                packages["orders-lib"]["compatible_tag"] = "cp310-cp310-win_amd64"
        else:
            passed = self.condition != "mismatch"
            value.update(passed=passed, outputs={o["name"]: {"passed": passed, "schema_matches": True,
                         "reference_rows": 3, "test_rows": 3, "reference_only": int(not passed),
                         "test_only": int(not passed), "partition_count_differences": 0} for o in outputs})
        return value

    def task_evidence(self, job, phase):
        marker = evidence_line(self.phase_proof(job, phase))
        encoded = json.dumps({"output": {"text/plain": marker + "\n"}, "events": []})
        return {"taskType": "PYTHON_TASK", "data": [{"type": "APPLICATION_JSON", "value": encoded}]}

    def notebook_output(self, job):
        book = json.loads(self.objects[self.jobs[job]["tasks"][0]["notebookPath"]][1])
        cells = {c["id"]: c for c in book["cells"]}
        def display(message):
            return [{"output_type": "display_data", "data": {"text/plain": message}}]
        if "libraries" in cells:
            message = "Invalid pip command format!" if self.condition == "pip_rejected" else "Successfully installed orders-lib-1.4.0"
            cells["libraries"]["outputs"] = display(message)
        cells["application"]["outputs"] = display(self.workload_stdout)
        probe, compare = [self.phase_proof(job, p) for p in ("probe", "compare")]
        proof = dict(phase="notebook", attempt=probe["attempt"], passed=probe["passed"] and compare["passed"],
                     session=dict(application_id="spark-one", driver_pid=7, library_root="/aidp/libraries/notebook-libraries/test-session"),
                     comparison_session=dict(application_id="spark-two" if self.condition == "changed_session" else "spark-one", driver_pid=7),
                     probe=probe, compare=compare, workload_completed=True)
        if "libraries" not in cells:
            del proof["session"]["library_root"]
        marker = evidence_line(proof)
        if self.condition == "source_only":
            cells["compare"]["source"].append("# " + marker)
            cells["application"]["outputs"] = display(marker)
        else:
            cells["compare"]["outputs"] = display(marker)
        return {"taskType": "NOTEBOOK_TASK", "isTruncated": False, "data": [{"type": "NOTEBOOK", "value": json.dumps(book)}]}

    def request(self, method, url, **opts):
        path = url[len(self.base):]
        if method == "POST" and path == "/jobs":
            key = f"job-{len(self.jobs) + 1}"
            self.jobs[key] = {**opts["json"], "key": key}
            self.writes.append((method, path))
            return Response(self.jobs[key], status=201)
        if method == "GET" and path == "/jobRuns":
            return Response({"items": [r for r in self.runs.values() if r["jobKey"] == opts["params"]["jobKey"]]})
        if method == "POST" and path == "/jobRuns":
            job = opts["json"]["jobKey"]
            assert job != "job-1" and opts["headers"]["opc-retry-token"]
            phases = [t["taskKey"] for t in self.jobs[job]["tasks"]]
            assert phases == (["main"] if self.jobs[job]["tasks"][0]["type"] == "NOTEBOOK_TASK" else ["probe", "main", "compare"])
            key = f"run-{len(self.runs) + 1}"
            self.runs[key] = {"key": key, "jobKey": job, "taskToTaskRunMap": {p: key + "." + p for p in phases}}
            self.run_requests.append(job)
            self.writes.append((method, path))
            if self.fail_after == path:
                self.fail_after = None
                raise OSError("simulated lost submission response")
            return Response(self.runs[key], status=201)
        if method == "GET" and path.startswith("/jobRuns/"):
            status = {"import_failed": "FAILED", "pending": "RUNNING"}.get(self.condition, "SUCCESS")
            return Response({**self.runs[path.split("/")[-1]], "state": {"status": status}})
        if path.startswith("/taskRuns/"):
            key = path.split("/")[2]
            run, phase = key.split(".")
            job = self.runs[run]["jobKey"]
            if method == "GET":
                status = ("FAILED" if phase == "probe" else "UPSTREAM_FAILED") if self.condition == "import_failed" else "SUCCESS"
                output_key = None if self.condition == "unpublished" and phase == "compare" else key + "-output"
                return Response({"key": key, "taskKey": phase, "jobKey": job, "jobRunKey": run,
                                 "outputKey": output_key, "state": {"status": status}})
            assert method == "POST" and path.endswith("/actions/fetchOutput")
            if self.jobs[job]["tasks"][0]["type"] == "NOTEBOOK_TASK":
                assert phase == "main"
                return Response(self.notebook_output(job))
            if phase == "main":
                encoded = json.dumps({"output": {"data": [{"type": "TEXT_PLAIN", "value": self.workload_stdout}]},
                                      "events": {"items": []}, "sparkQueryEvents": []})
                return Response({"taskType": "PYTHON_TASK", "data": [{"type": "APPLICATION_JSON", "value": encoded}]})
            if self.condition == "unpublished" and phase == "compare":
                assert opts["json"] == {}
                self.condition = "match"
                return Response({"data": []})
            assert opts["json"] == {"outputKey": key + "-output"}
            if self.condition == "truncated" and phase == "compare":
                return Response({"data": [], "isTruncated": True})
            return Response(self.task_evidence(job, phase))
        return super().request(method, url, **opts)


class VerifyTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        tmp_patch = patch("tempfile.tempdir", str(self.root))
        tmp_patch.start()
        self.addCleanup(tmp_patch.stop)
        self.target = self.root / "target.json"
        self.target.write_text(json.dumps({"provided_packages": {"six": "1.16.0"},
            "deployment": {"instance_id": "instance", "workspace_key": "ws",
            "cluster_key": "cluster", "workspace_folder": "/Workspace/Shared/migrations", "run_as": "qa-principal"}}))
        self.script = self.root / "orders.py"
        self.script.write_text("raise RuntimeError('The CLI must not execute application code locally')\n")
        self.archive = self.root / "archive.zip"
        filename, files = distribution("orders_lib", requires=["six>=1.14"])
        six_wheel, six_files = distribution("six", "1.16.0")
        _, expanded = distribution("replay_utils")
        self.archive.write_bytes(zip_bytes({filename: zip_bytes(files), six_wheel: zip_bytes(six_files),
            **{"python/lib/python3.11/site-packages/" + name: data for name, data in expanded.items()}}))
        self.output = "oci://prod@ns/orders/day=20"
        self.run = {"id": "df-run", "applicationId": "app", "lifecycleState": "SUCCEEDED", "language": "PYTHON",
                    "fileUri": "oci://code@ns/orders.py", "archiveUri": "oci://code@ns/archive.zip",
                    "arguments": ["--input", "oci://input@ns/day=20", "--output", self.output, "private literal", ""]}
        self.source = self.root / "run.json"
        self.source.write_text(json.dumps(self.run))
        self.case = self.root / "parity.yaml"
        self.case_data = {"test_root": "oci://qa@ns/test", "imports": {"orders-lib": ["orders_lib"]},
                          "outputs": [{"name": "orders", "format": "parquet", "argument_index": 3,
                                       "reference": self.output, "partition_by": ["day"]}]}
        self.case.write_text(json.dumps(self.case_data))
        self.ws = Workflows()
        self.client = aidp.Workbench(self.ws, "https://aidp.example", json.loads(self.target.read_text())["deployment"])
        p = patch("df2aidp.aidp.connect", return_value=self.client)
        self.connect = p.start()
        self.addCleanup(p.stop)
        self.plan = self.root / "plan.json"
        self.cli("plan", "--run", self.source, "--target", self.target, "--archive", self.archive,
                 "--script", self.script, "--out", self.root)
        self.applied = self.cli("apply", self.plan, "--source", self.source, "--script", self.script, "--archive", self.archive)
        self.original = json.dumps(self.ws.jobs["job-1"], sort_keys=True)

    def cli(self, *args, code=0):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = main([*map(str, args), "--format", "json"])
        self.assertEqual(status, code, stdout.getvalue() + stderr.getvalue())
        return json.loads(stdout.getvalue()) if stdout.getvalue() else stderr.getvalue()

    def verify(self, *args, code=0):
        return self.cli("verify", self.plan, "--case", self.case, "--reference-run", self.source, *args, code=code)

    def test_session_zone_matches_or_fails_independently_of_output_parity_in_both_task_types(self):
        self.run["configuration"] = {SESSION_TIME_ZONE: "America/Los_Angeles"}
        self.source.write_text(json.dumps(self.run))
        for scope in ("cluster", "notebook"):
            self.cli("plan", "--run", self.source, "--target", self.target, "--archive", self.archive,
                     "--script", self.script, "--library-scope", scope, "--out", self.root)
            self.cli("apply", self.plan, "--source", self.source, "--script", self.script, "--archive", self.archive)
            with patch("df2aidp.verify.reference_zone", return_value="UTC") as measured:
                for label, stdout, code, status in [
                    ("equal", MARKER + "UTC", 0, "match"),
                    ("different", MARKER + "America/Los_Angeles", 1, "mismatch"),
                    ("absent", "work completed", 2, "unavailable"),
                    ("ambiguous", MARKER + "UTC\n" + MARKER + "GMT", 2, "unavailable"),
                ]:
                    self.ws.workload_stdout = stdout
                    report = self.verify("--attempt", label, code=code)
                    check = report["spark_configuration"][SESSION_TIME_ZONE]
                    self.assertEqual((check["reference_configured"], check["reference_effective"], check["status"]),
                                     ("America/Los_Angeles", "UTC", status))
                    self.assertTrue(report["tasks"]["compare"]["evidence"]["passed"])
                    self.assertEqual(measured.call_args.args[0], self.run["id"])
                    if code == 1:
                        self.assertEqual(check["aidp_effective"], "America/Los_Angeles")

    def test_inherited_zone_is_explicitly_unassessed_and_can_be_checked(self):
        with patch("df2aidp.verify.reference_zone", side_effect=ValueError("missing observation")) as measure:
            self.assertEqual(self.verify()["spark_configuration"][SESSION_TIME_ZONE]["status"], "not_requested")
            measure.assert_not_called()
            self.case.write_text(json.dumps({**self.case_data, "check_session_time_zone": True}))
            writes = list(self.ws.writes)
            result = self.verify(code=2)
            self.assertEqual(result["spark_configuration"][SESSION_TIME_ZONE]["status"], "unavailable")
            self.assertEqual(self.ws.writes, writes)
            self.assertNotIn("run_key", result)
        with patch("df2aidp.verify.reference_zone", return_value="UTC"):
            self.assertEqual(self.verify()["status"], "passed")

    def test_changed_time_zone_on_same_reference_export_is_rejected(self):
        self.source.write_text(json.dumps({**self.run, "configuration": {SESSION_TIME_ZONE: "UTC"}}))
        writes = list(self.ws.writes)
        self.assertIn(SESSION_TIME_ZONE, self.verify(code=2))
        self.assertEqual(writes, self.ws.writes)

    def test_application_plan_uses_the_selected_reference_runs_effective_time_zone(self):
        app = self.root / "application.json"
        app.write_text(json.dumps({**self.run, "id": self.run["applicationId"], "configuration": {SESSION_TIME_ZONE: "UTC"}}))
        self.cli("plan", "--application", app, "--target", self.target, "--archive", self.archive,
                 "--script", self.script, "--out", self.root)
        self.cli("apply", self.plan, "--source", app, "--script", self.script, "--archive", self.archive)
        self.source.write_text(json.dumps({**self.run, "configuration": {SESSION_TIME_ZONE: "Europe/Paris"}}))
        self.ws.workload_stdout = MARKER + "Asia/Tokyo"
        with patch("df2aidp.verify.reference_zone", return_value="Asia/Tokyo") as measure:
            check = self.verify()["spark_configuration"][SESSION_TIME_ZONE]
        self.assertEqual(measure.call_args.args[0], self.run["id"])
        self.assertEqual((check["reference_configured"], check["reference_effective"], check["aidp_effective"]),
                         ("Europe/Paris", "Asia/Tokyo", "Asia/Tokyo"))

    def test_unset_time_zone_keeps_the_existing_release_and_legacy_plan_usable(self):
        legacy = json.loads(self.plan.read_text())
        del legacy["source"]["spark_configuration"], legacy["required_spark_checks"]
        self.plan.write_text(json.dumps(legacy))
        applied = self.cli("apply", self.plan, "--source", self.source, "--script", self.script, "--archive", self.archive)
        self.assertEqual(applied["job_key"], self.applied["job_key"])
        self.assertEqual(applied["release_id"], self.applied["release_id"])
        self.assertEqual(self.verify()["status"], "passed")

    def test_reference_stdout_handles_oci_record_padding_gzip_and_conflicting_observations(self):
        log = b"Data Flow log\x00\x00" + (MARKER + "America/Los_Angeles\n").encode()
        for payload in (log, gzip.compress(log)):
            response = SimpleNamespace(iter_content=lambda size: (payload[:5], payload[5:]))
            self.assertEqual(zone_from_response(response), "America/Los_Angeles")
        for tail, error in [(MARKER + "UTC", "multiple"), (MARKER + "bad zone", "Invalid")]:
            with self.assertRaisesRegex(ValueError, error):
                zone_from_response(SimpleNamespace(iter_content=lambda size: [log, tail.encode()]))

    def test_notebook_replays_the_applied_cells_and_requires_native_installer_and_node_evidence(self):
        self.cli("plan", "--run", self.source, "--target", self.target, "--archive", self.archive, "--script", self.script,
                 "--library-scope", "notebook", "--out", self.root)
        with patch.object(self.client, "libraries", side_effect=AssertionError("cluster-scoped library operation")):
            applied = self.cli("apply", self.plan, "--source", self.source, "--script", self.script, "--archive", self.archive)
            report = self.verify()
            self.assertEqual(self.verify(), report)
            self.assertEqual(set(report["tasks"]), {"probe", "main", "compare"})
            self.assertEqual({task["key"] for task in report["tasks"].values()}, {report["notebook_task"]["key"]})
            self.assertEqual(report["notebook_installation"]["status"], "installed")
            self.assertEqual(report["comparison_session"]["application_id"], report["notebook_session"]["application_id"])
            task, = self.ws.jobs[report["job_key"]]["tasks"]
            def sources(path):
                return {c["id"]: "".join(c["source"]) for c in json.loads(self.ws.objects[path][1])["cells"]}
            original, replay = sources(applied["notebook"]), sources(task["notebookPath"])
            self.assertNotIn("notebook_wheel_origin", "".join(original.values()))
            helper = str(PurePosixPath(task["notebookPath"]).with_name("verify_runtime.py"))
            self.assertIn(hashlib.sha256(self.ws.objects[helper][1]).hexdigest(), replay["probe"])
            self.assertEqual(list(replay), ["libraries", "run-pinned", "arguments", "probe", "application", "compare"])
            for unchanged in ("libraries", "run-pinned", "application"):
                self.assertEqual(replay[unchanged], original[unchanged])
            replay_args = ast.literal_eval(ast.parse(replay["arguments"]).body[0].value)
            self.assertEqual(replay_args, [*self.run["arguments"][:3], report["outputs"][0]["test"], *self.run["arguments"][4:]])
            for condition, code, status in [("pip_rejected", 1, "failed"), ("mismatch", 1, "failed"), ("global_copy", 2, "inconclusive"),
                                            ("source_only", 2, "inconclusive"), ("changed_session", 2, "inconclusive")]:
                with self.subTest(condition=condition):
                    self.ws.condition = condition
                    other = self.verify("--attempt", condition, code=code)
                    self.assertEqual(other["status"], status)
                    self.assertNotEqual(other["outputs"][0]["test"], report["outputs"][0]["test"])

    def test_notebook_runtime_only_preserves_script_invocation_and_restores_the_interpreter(self):
        args = ["a b", "", "'quoted'", "--output=oci://qa@ns/path"]
        original_argv, original_path = sys.argv, list(sys.path)
        self.script.write_text("import json, sys\nfrom pathlib import Path\n"
                               "Path(__file__).with_suffix('.result').write_text(json.dumps([__name__, __file__, sys.argv, sys.path[0]]))\n"
                               "raise SystemExit(0)\n")
        def execute():
            book = json.loads(notebook.render(str(self.script), file_hash(self.script), args))
            self.assertEqual([c["id"] for c in book["cells"]], ["run-pinned", "arguments", "application"])
            namespace = {}
            for cell in book["cells"]:
                exec("".join(cell["source"]), namespace)
        execute()
        self.assertEqual(json.loads(self.script.with_suffix(".result").read_text()),
                         ["__main__", str(self.script), [str(self.script), *args], original_path[0]])
        self.script.write_text("raise SystemExit(7)\n")
        with self.assertRaises(SystemExit) as raised:
            execute()
        self.assertEqual(raised.exception.code, 7)
        self.assertIs(sys.argv, original_argv)
        self.assertEqual(sys.path, original_path)

    def test_notebook_executes_the_checked_bytes_and_rejects_a_changed_helper(self):
        content = b"from dataclasses import dataclass\n@dataclass\nclass Result:\n    value: int\nanswer = Result(42).value\n"
        digest = hashlib.sha256(content).hexdigest()
        self.script.write_bytes(content)
        with patch.object(Path, "read_bytes", side_effect=[content, b"raise AssertionError()"]) as read:
            result = notebook.run_pinned(str(self.script), digest, "_sample_helper", [])
        read.assert_called_once()
        self.assertEqual(result["answer"], 42)
        self.script.write_bytes(b"raise AssertionError('unexpected execution')")
        with self.assertRaisesRegex(ValueError, "planned SHA-256"):
            notebook.run_pinned(str(self.script), digest, "_sample_helper", [])

    def test_csv_header_is_per_output_and_boolean(self):
        settings = {"test_root": "oci://tests@ns/replays", "outputs": [
            {"name": "first", "format": "csv", "reference": "oci://refs@ns/first", "argument_index": 0},
            {"name": "second", "format": "csv", "reference": "oci://refs@ns/second", "argument_index": 1, "header": True}]}
        args = [o["reference"] for o in settings["outputs"]]
        _, outputs = output_bindings(settings, args, "attempt")
        self.assertEqual([o["header"] for o in outputs], [False, True])
        for fmt, header in (("csv", "true"), ("parquet", False)):
            with self.subTest(fmt=fmt, header=header), self.assertRaisesRegex(ValueError, "boolean header"):
                settings["outputs"][0].update(format=fmt, header=header)
                output_bindings(settings, args, "attempt")

    def test_replay_keeps_the_applied_session_setup_ahead_of_probe_and_script(self):
        zone = "America/Los_Angeles"
        for lock, hashes in [(None, None), ("/workspace/requirements.txt", {"example": "0" * 64})]:
            applied = notebook.render(str(self.script), file_hash(self.script), ["source"], lock, hashes, session_time_zone=zone)
            replay = notebook.replay(applied, ["fresh-sink"], {}, "/workspace/verify_runtime.py", "0" * 64)
            original, cells = [json.loads(book)["cells"] for book in (applied, replay)]
            ids = [c["id"] for c in cells]
            setup = next(c for c in original if c["id"] == "spark-session")
            self.assertEqual(cells[ids.index("spark-session")], setup)
            self.assertEqual(ids[ids.index("spark-session"):], ["spark-session", "arguments", "probe", "application", "compare"])
            settings = {}
            session = SimpleNamespace(conf=SimpleNamespace(set=settings.__setitem__))
            builder = SimpleNamespace(getOrCreate=lambda: session)
            sql = SimpleNamespace(SparkSession=SimpleNamespace(builder=builder))
            with patch.dict(sys.modules, {"pyspark.sql": sql}):
                exec("".join(setup["source"]), {})
            self.assertEqual(settings, {SESSION_TIME_ZONE: zone})

    def test_notebook_reuses_all_runtime_providers_without_an_installer_cell(self):
        target = json.loads(self.target.read_text())
        target["provided_packages"].update({"orders-lib": "1.4.0", "replay-utils": "1.4.0"})
        self.target.write_text(json.dumps(target))
        self.cli("plan", "--run", self.source, "--target", self.target, "--archive", self.archive, "--script", self.script,
                 "--library-scope", "notebook", "--out", self.root)
        applied = self.cli("apply", self.plan, "--source", self.source, "--script", self.script, "--archive", self.archive)
        self.assertEqual(applied["staged_wheels"], {})
        report = self.verify()
        self.assertEqual(report["notebook_installation"], {"status": "runtime_only", "wheels": {}})
        self.assertNotIn("library_root", report["notebook_session"])

    def test_global_or_unattested_wheel_cannot_pass_the_notebook_bootstrap(self):
        def package(path, origin):
            return SimpleNamespace(locate_file=lambda p: path, metadata={"Name": "pilot"}, read_text=lambda p: json.dumps(origin))
        digest = "a" * 64
        local = "/aidp/libraries/notebook-libraries/example/lib/python3.11/site-packages"
        origin = {"archive_info": {"hashes": {"sha256": digest}}}
        self.assertEqual(notebook_wheel_origin(package(local, origin), digest)["installed_wheel_sha256"], digest)
        for path, provenance in [("/aidp/libraries/python/amd", origin), (local, {}), (local, {"archive_info": {"hash": "sha256=bad"}})]:
            with self.subTest(path=path, provenance=provenance), self.assertRaises(ValueError):
                notebook_wheel_origin(package(path, provenance), digest)

    def test_applied_release_runs_with_reference_inputs_and_isolated_sinks(self):
        self.source.write_text(json.dumps({**self.run, "id": "another-run", "arguments":
                              ["--input", "oci://input@ns/fixed-partition", "--output", self.output, "private literal", ""]}))
        report = self.verify()
        self.assertEqual(report["status"], "passed")
        self.assertEqual(report["reference_run_id"], "another-run")
        self.assertEqual(report["tasks"]["probe"]["evidence"]["expected_executors"], ["1", "2"])
        clone = self.ws.jobs[report["job_key"]]
        packages = self.ws.config(report["job_key"])["packages"]
        self.assertEqual(set(packages), {"orders-lib", "six", "replay-utils"})
        self.assertEqual(packages["six"], {"version": "1.16.0", "modules": [], "runtime": True})
        self.assertEqual(packages["orders-lib"]["wheel_tags"], ["py3-none-any"])
        probe, replay, compare = clone["tasks"]
        original = self.ws.jobs[report["applied_job_key"]]
        self.assertEqual(clone["runAs"], original["runAs"])
        self.assertEqual(replay["filePath"], original["tasks"][0]["filePath"])
        self.assertEqual(replay["cluster"], original["tasks"][0]["cluster"])
        self.assertEqual(replay["dependsOn"], [{"taskKey": "probe"}])
        self.assertEqual(compare["dependsOn"], [{"taskKey": "main"}])
        self.assertEqual(probe["filePath"], compare["filePath"])
        self.assertNotIn("schedule", clone)
        target = report["outputs"][0]["test"]
        self.assertTrue(target.startswith("oci://qa@ns/test/"))
        self.assertEqual(json.loads(replay["commandLineArguments"])[1:],
                         ["--input", "oci://input@ns/fixed-partition", "--output", target, "private literal", ""])
        self.assertEqual(json.dumps(original, sort_keys=True), self.original)
        self.assertNotIn("private literal", Path(report["report"]).read_text())
        self.assertEqual(json.loads(Path(report["report"]).read_text()), report)
        self.assertEqual(self.verify(), report)
        again = self.verify("--attempt", "second")
        self.assertNotEqual(target, again["outputs"][0]["test"])
        self.assertEqual(len(self.ws.run_requests), 2)

    def test_output_disagreement_and_failed_import_gate(self):
        self.ws.condition = "mismatch"
        mismatch = self.verify(code=1)
        self.assertEqual(mismatch["tasks"]["compare"]["evidence"]["outputs"]["orders"]["reference_only"], 1)
        self.ws.condition = "import_failed"
        failed = self.verify("--attempt", "imports", code=1)
        self.assertEqual(failed["tasks"]["main"]["status"], "UPSTREAM_FAILED")
        self.assertEqual(failed["tasks"]["probe"]["evidence"]["missing_executors"], ["2"])

    def test_missing_evidence_cannot_pass_and_can_be_refetched(self):
        for reason in ("truncated", "missing_worker", "wrong_worker_environment", "wrong_wheel_tag"):
            self.ws.condition = reason
            self.assertEqual(self.verify("--attempt", reason, code=2)["status"], "inconclusive")
            self.ws.condition = "match"
            self.assertEqual(self.verify("--attempt", reason)["status"], "passed")
        self.assertEqual(len(self.ws.run_requests), 4)

    def test_resume_lost_run_creation_and_poll_timeout(self):
        self.ws.fail_after = "/jobRuns"
        self.assertIn("lost submission", self.verify(code=2)["reason"])
        self.ws.condition = "pending"
        with patch("df2aidp.verify.wait", side_effect=ValueError("Timed out waiting for the run")):
            pending = self.verify(code=2)
        self.assertEqual(pending["run_key"], "run-1")
        self.ws.condition = "match"
        self.assertEqual(self.verify()["run_key"], "run-1")
        self.assertEqual(len(self.ws.run_requests), 1)

    def test_terminal_run_waits_for_task_output_publication(self):
        self.ws.condition = "unpublished"
        with patch("df2aidp.verify.wait") as wait:
            self.assertEqual(self.verify()["status"], "passed")
        wait.assert_called_once()
        self.assertEqual(len(self.ws.run_requests), 1)

    def test_preflight_rejects_wrong_reference_and_source_drift(self):
        writes = list(self.ws.writes)
        for key, val in (("applicationId", "other"), ("lifecycleState", "FAILED"), ("fileUri", "oci://code@ns/other.py"),
                         ("archiveUri", "oci://code@ns/other.zip"), ("arguments", self.run["arguments"] + ["changed"])):
            self.source.write_text(json.dumps({**self.run, key: val}))
            self.verify(code=2)
        self.source.write_text(json.dumps(self.run))
        self.ws.objects[self.applied["script"]] = "FILE", b"different"
        self.assertIn("script has changed", self.verify(code=2)["reason"])
        self.assertEqual(writes, self.ws.writes)
        Path(self.applied["journal"]).unlink()
        self.assertIn("Apply this plan", self.verify(code=2))

    def test_invalid_write_bindings_fail_before_any_cloud_write(self):
        writes = list(self.ws.writes)
        for changes in ({"outputs": []}, {"test_root": "oci://prod@ns/orders"}, {"test_root": "oci://input@ns"},
                        {"test_root": "oci://qa@ns/../prod"}, {"imports": {"unplanned": ["sys"]}},
                        {"outputs": [{**self.case_data["outputs"][0], "argument_index": 1}]}):
            self.case.write_text(json.dumps({**self.case_data, **changes}))
            self.verify(code=2)
        self.assertEqual(writes, self.ws.writes)

    def test_table_and_inline_argument_bindings(self):
        case = {"test_schema": "qa.test", "outputs": [{"name": "daily", "format": "table", "argument_index": 1,
                "reference": "prod.sales.daily", "snapshot": "hist.snap.run_1"}]}
        replay, outputs = output_bindings(case, ["a", "--table=prod.sales.daily", "a"], "123")
        self.assertEqual(replay, ["a", "--table=qa.test.df2aidp_123_daily", "a"])
        self.assertEqual(outputs[0]["reference"], "hist.snap.run_1")
        with self.assertRaises(ValueError):
            output_bindings({**case, "test_schema": "prod.sales"}, ["a", "--table=prod.sales.daily"], "123")
        with self.assertRaisesRegex(ValueError, "shares a write location"):
            output_bindings({**case, "outputs": case["outputs"] + [
                {**case["outputs"][0], "name": "daily_again", "argument_index": 0}]},
                ["prod.sales.daily", "--table=prod.sales.daily"], "123")
        replay, _ = output_bindings(case, ["prod.sales.daily_history", "--table=prod.sales.daily"], "123")
        self.assertEqual(replay[0], "prod.sales.daily_history")
        with self.assertRaisesRegex(ValueError, "unbound argument"):
            output_bindings(case, ['{"sink":"PROD.sales.daily"}', "--table=prod.sales.daily"], "123")

    def test_pinned_input_snapshot_and_test_identity(self):
        frozen = "oci://snapshots@ns/df-run/inputs"
        binding = {"argument_index": 1, "reference": self.run["arguments"][1], "snapshot": frozen}
        self.case.write_text(json.dumps({**self.case_data, "inputs": [binding], "run_as": "restricted-test-account"}))
        report = self.verify()
        job = self.ws.jobs[report["job_key"]]
        self.assertEqual(job["runAs"], "restricted-test-account")
        self.assertEqual(json.loads(job["tasks"][1]["commandLineArguments"])[2], frozen)
        self.assertEqual(report["inputs"], [binding])

    def test_remote_reference_run_lookup(self):
        with patch("df2aidp.source.oci_read", return_value=json.dumps({"data": self.run}).encode()) as read:
            self.cli("verify", self.plan, "--case", self.case, "--reference-run-id", self.run["id"])
        self.assertEqual(read.call_args.args[1], ["data-flow", "run", "get", "--run-id", self.run["id"]])

    def test_runtime_detects_wrong_versions_and_missing_modules(self):
        import importlib.metadata
        version = importlib.metadata.version("packaging")
        for expected, modules, ok in ((version, ["packaging.version"], True), ("0.0", [], False),
                                      (version, ["packaging.missing_module"], False)):
            result = node_imports({"packaging": {"version": expected, "modules": modules, "runtime": False}}, {})
            self.assertEqual(result["passed"], ok)

    def test_compatibility_checks_the_node_even_when_imports_succeed(self):
        import importlib.metadata
        spec = {"packaging": {"version": importlib.metadata.version("packaging"), "modules": ["packaging"],
                              "runtime": False, "wheel_tags": ["py3-none-any"]}}
        env = default_environment()
        result = node_imports(spec, {"platform_machine": "another-architecture"})
        self.assertTrue(result["packages"]["packaging"]["passed"])
        self.assertFalse(result["passed"])
        self.assertEqual(result["environment_mismatches"]["platform_machine"]["observed"], env["platform_machine"])
        spec["packaging"]["wheel_tags"] = ["cp27-cp27m-win32"]
        result = node_imports(spec, {"python_version": env["python_version"]})
        self.assertIn("wheel tag", result["packages"]["packaging"]["error"])

    def test_live_python_constraints_and_active_dependency_markers(self):
        dist = SimpleNamespace(version="1", metadata={"Requires-Python": ">=99"}, requires=[],
                               read_text=lambda name: {"WHEEL": "Tag: py3-none-any", "top_level.txt": "json"}.get(name))
        spec = {"app": {"version": "1", "modules": ["json"], "runtime": False, "wheel_tags": ["py3-none-any"]}}
        with patch("df2aidp.verify_runtime.metadata.distribution",
                   side_effect=lambda name: dist if name == "app" else SimpleNamespace(version="2")):
            self.assertIn("Requires Python", node_imports(spec, {})["packages"]["app"]["error"])
            dist.metadata["Requires-Python"] = ">=3"
            dist.requires = ['dep>=3; extra == "analytics"', 'other>=3; python_version < "2"']
            proof = node_imports(spec, {})["packages"]["app"]
            self.assertTrue(proof["passed"])
            self.assertEqual(proof["dependencies"], {})
            spec["app"]["extras"] = ["analytics"]
            self.assertIn("Requires dep>=3, found 2", node_imports(spec, {})["packages"]["app"]["error"])

    def test_cached_import_reports_its_actual_version_and_path_on_scope_failure(self):
        import packaging
        root = "/aidp/libraries/notebook-libraries/example"
        digest = "0" * 64
        spec = {"packaging": {"version": packaging.__version__, "modules": ["packaging"], "wheel_sha256": digest,
                              "wheel_tags": ["py3-none-any"], "notebook_root": root}}
        origin = {"notebook_root": root, "distribution_path": root + "/site-packages", "installed_wheel_sha256": digest}
        with patch("df2aidp.verify_runtime.notebook_wheel_origin", return_value=origin):
            checked = node_imports(spec, {})["packages"]["packaging"]
        self.assertFalse(checked["passed"])
        self.assertIn("outside", checked["error"])
        self.assertEqual(checked["import_paths"]["packaging"], [str(Path(packaging.__file__).resolve())])
        self.assertEqual(checked["module_versions"]["packaging"], packaging.__version__)

    def test_runtime_copy_requires_identical_imported_file_bytes_and_a_planned_runtime_provider(self):
        from df2aidp.verify import verified_import_paths
        from df2aidp.verify_runtime import CompatibilityError, runtime_file_match
        from pathlib import PurePosixPath

        record = Path("pkg") / "core.so"
        runtime, scoped = self.root.resolve() / "runtime", self.root.resolve() / "notebook"
        for folder in (runtime, scoped):
            (folder / "pkg").mkdir(parents=True)
            (folder / record).write_bytes(b"ELF fixture")
        dist = SimpleNamespace(files=[record], locate_file=lambda p: scoped / p)
        match = runtime_file_match(dist, runtime / record, "pkg.core")
        proof = {"modules": ["pkg.core"], "import_paths": {"pkg.core": [str(runtime / record)]},
                 "runtime_file_matches": {"pkg.core": match}}
        self.assertTrue(verified_import_paths(proof, {"runtime": True}, PurePosixPath(scoped)))
        self.assertFalse(verified_import_paths(proof, {"runtime": False}, PurePosixPath(scoped)))
        self.assertFalse(verified_import_paths(proof, {"runtime": True}, PurePosixPath(scoped / "another")))
        (runtime / record).write_bytes(b"different")
        with self.assertRaises(CompatibilityError):
            runtime_file_match(dist, runtime / record, "pkg.core")
