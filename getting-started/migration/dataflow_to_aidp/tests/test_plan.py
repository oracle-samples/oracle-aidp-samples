import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile

from wheel_fixture import console_wheel, dates_wheel, distribution, zip_bytes


PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT))
SITE = "python/lib64/python3.11/site-packages/"


class PlanCliTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.dates = dates_wheel(self.root)
        self.script = self.root / "app.py"
        self.script.write_text("pass\n")
        self.app = self.root / "app.json"
        self.app.write_text(json.dumps({"data": {"id": "app-1", "language": "PYTHON", "type": "BATCH",
                                                   "archive-uri": "oci://apps@ns/default.zip"}}))
        self.archive = self.root / "archive.zip"
        self.target = self.root / "target.yaml"
        self.target.write_text('python_version: "3.11.9"\nprovided_packages:\n  six: "1.16.0"\n')

    def cli(self, *args, env=None, pin=True):
        if pin:
            args = (*args, "--script", self.script)
        return subprocess.run([sys.executable, "-m", "df2aidp", "plan", *map(str, args)], cwd=self.root,
                              env={**os.environ, "PYTHONPATH": str(PROJECT), **(env or {})},
                              text=True, capture_output=True)

    def assess(self, contents, *args, status, target=True):
        self.archive.write_bytes(zip_bytes(contents))
        flags = ["--target", self.target] if target else []
        result = self.cli("--application", self.app, "--archive", self.archive, "--format", "json", *flags, *args)
        self.assertEqual(result.returncode, status, result.stderr + result.stdout)
        return json.loads(result.stdout)

    def test_session_time_zone_is_flagged_with_run_override_and_no_assumed_default(self):
        from df2aidp.source import SESSION_TIME_ZONE, configured_time_zone, launch_arguments

        app = json.loads(self.app.read_text())["data"]
        self.app.write_text(json.dumps({**app, "configuration": {SESSION_TIME_ZONE: "UTC"}}))
        application_plan = self.assess({}, status=0)
        self.assertEqual(application_plan["required_spark_checks"], [SESSION_TIME_ZONE])
        self.assertEqual(application_plan["source"]["spark_configuration"], {SESSION_TIME_ZONE: "UTC"})
        run = self.root / "run.json"
        base = {**app, "id": "run", "applicationId": app["id"]}
        for zone in ("America/Los_Angeles", None):
            run.write_text(json.dumps({**base, "configuration": {SESSION_TIME_ZONE: zone} if zone else {}}))
            plan = self.assess({}, "--run", run, status=0)
            self.assertEqual(plan["source"]["spark_configuration"], {SESSION_TIME_ZONE: zone})
            self.assertEqual(plan["required_spark_checks"], [SESSION_TIME_ZONE] if zone else [])
            text = self.cli("--run", run, "--archive", self.archive).stdout
            self.assertIn(SESSION_TIME_ZONE, text)
            self.assertIn(zone or "unspecified", text)
        for option in ("--conf ", "--conf="):
            command = f"spark-submit {option}{SESSION_TIME_ZONE}=UTC oci://b@n/app.py --conf {SESSION_TIME_ZONE}=GMT"
            self.assertEqual(configured_time_zone({"execute": command}), "UTC")
            self.assertEqual(launch_arguments({"execute": command}),
                             ("oci://b@n/app.py", ["--conf", SESSION_TIME_ZONE + "=GMT"]))
        with self.assertRaisesRegex(ValueError, "Spark submit options"):
            launch_arguments({"execute": "spark-submit --conf spark.unknown=1 oci://b@n/app.py"})

    def test_launch_issues_and_unhandled_spark_settings_block_readiness(self):
        self.archive.write_bytes(zip_bytes({}))
        app = json.loads(self.app.read_text())["data"]
        script = "oci://apps@ns/app.py"
        self.app.write_text(json.dumps({**app, "execute": f"spark-submit --conf spark.executor.memory=4g {script}"}))
        for fmt in ("json", "text"):
            out = self.cli("--application", self.app, "--archive", self.archive, "--format", fmt)
            self.assertEqual(out.returncode, 1)
            self.assertIn("needs an explicit migration of its Spark submit options", out.stdout)
        config = {"spark.sql.ansi.enabled": "true", "spark.sql.legacy.timeParserPolicy": "LEGACY"}
        self.app.write_text(json.dumps({**app, "configuration": config}))
        findings = self.assess({}, status=1)["findings"]
        self.assertEqual(len(findings), 2)
        self.assertTrue(all(any(key in finding for finding in findings) for key in config))
        self.app.write_text(json.dumps({**app, "execute": f"{script} --files data --jars chart"}))
        self.assertEqual(self.assess({}, status=0)["findings"], [])
        no_pin = self.cli("--application", self.app, "--archive", self.archive, "--format", "json", pin=False)
        self.assertEqual(no_pin.returncode, 1)
        self.assertIn("Supply --script", json.loads(no_pin.stdout)["findings"][0])

    def test_packager_console_scripts_keep_claims_and_reuse_only_a_matching_wheel(self):
        name, wheel = console_wheel()
        installed = dict(wheel)
        metadata = "sample_cli-1.0.0.dist-info/"
        installed[metadata + "RECORD"] = (Path(__file__).parent / "fixtures/packager-console-record.csv").read_bytes()
        for filename in ("INSTALLER", "direct_url.json", "REQUESTED"):
            installed[metadata + filename] = b""
        contents = {SITE + path: data for path, data in installed.items()}
        contents["python/bin/sample-command"] = b"generated console script"
        report = self.assess(contents, status=1)
        lib, = report["libraries"]
        self.assertEqual(lib["action"], "needs_build")
        self.assertIn("console scripts", lib["reason"])
        contents["python/lib/user/" + name] = zip_bytes(wheel)
        lib, = self.assess(contents, status=0)["libraries"]
        self.assertEqual(lib["provider"], "archive_wheel")
        other_name, other = distribution("sample_cli", "1.0.0", files={"sample_cli.py": b"other build"})
        contents["python/lib/user/" + other_name] = zip_bytes(other)
        self.assertTrue(any(item["action"] == "review" for item in self.assess(contents, status=1)["libraries"]))

    @unittest.skipUnless(os.environ.get("DF2AIDP_PACKAGER_ARCHIVE"), "set the path to the official packager test ZIP")
    def test_original_data_flow_packager_archive(self):
        source = Path(os.environ["DF2AIDP_PACKAGER_ARCHIVE"])
        self.archive.write_bytes(source.read_bytes())
        name, _ = console_wheel()
        for add_wheel, status in ((False, 1), (True, 0)):
            if add_wheel:
                with ZipFile(self.archive, "a") as z:
                    z.write(source.with_name(name), "python/lib/user/" + name)
            out = self.cli("--application", self.app, "--archive", self.archive, "--format", "json")
            self.assertEqual(out.returncode, status, out.stderr + out.stdout)
            lib, = json.loads(out.stdout)["libraries"]
            self.assertEqual(lib["action"], "reuse" if add_wheel else "needs_build")
            self.assertEqual(lib["name"], "sample_cli")

    def test_startup_file_requires_review_for_shared_install_only(self):
        name, wheel = distribution("pthdemo", files={"pthdemo.pth": b"extra_modules\n"})
        lib, = self.assess({name: zip_bytes(wheel)}, status=1)["libraries"]
        self.assertEqual(lib["action"], "review")
        self.assertIn(".pth", lib["reason"])
        lib, = self.assess({name: zip_bytes(wheel)}, "--library-scope", "notebook", status=0)["libraries"]
        self.assertEqual(lib["provider"], "archive_wheel")

    def test_mixed_archive_uses_run_override_and_reports_all_actions(self):
        _, installed = distribution()
        old, native = distribution("native", tag="cp38-cp38-manylinux_2_17_x86_64")
        contents = {SITE + p: b for p, b in installed.items()}
        contents.update({self.dates.name: self.dates.read_bytes(), old: zip_bytes(native), "version.txt": b"3",
                         "java/connector.jar": b"fixture"})
        run = self.root / "run.json"
        run.write_text(json.dumps({"applicationId": "app-1", "id": "run-2", "language": "PYTHON",
                                   "archiveUri": "oci://apps@ns/override.zip"}))
        report = self.assess(contents, "--run", run, "--out", self.root / "out", status=1)
        self.assertEqual(report["source"]["archive_uri"], "oci://apps@ns/override.zip")
        self.assertEqual(report["archive"]["sha256"], hashlib.sha256(self.archive.read_bytes()).hexdigest())
        self.assertEqual(report["summary"], {"reuse": 1, "reconstruct": 1, "needs_build": 1, "review": 1})
        entries = {entry["name"]: entry for entry in report["libraries"]}
        self.assertEqual(entries["orders_etl"]["wheel"], "orders_etl-1.4.0-py3-none-any.whl")
        self.assertEqual(entries["sampledates"]["sha256"], hashlib.sha256(self.dates.read_bytes()).hexdigest())
        self.assertIn("cp38", entries["native"]["tags"][0])
        self.assertEqual(json.loads((self.root / "out/plan.json").read_text()), report)
        text = self.cli("--run", run, "--archive", self.archive)
        self.assertIn("Needs a compatible build (1)", text.stdout)
        self.assertIn(old, text.stdout)

    def test_installed_distribution_and_matching_original(self):
        with ZipFile(self.dates) as wheel:
            contents = {SITE + n: wheel.read(n) for n in wheel.namelist()}
        contents[SITE + "sampledates/__pycache__/calendar.cpython-311.pyc"] = b"installer cache"
        report = self.assess(contents, status=0)
        self.assertEqual(report["libraries"][0]["wheel"], self.dates.name)
        self.assertEqual(report["summary"]["reconstruct"], 1)
        contents["python/lib/user/" + self.dates.name] = self.dates.read_bytes()
        report = self.assess(contents, status=0)
        self.assertEqual(report["summary"]["reuse"], 1)
        self.assertEqual(len(report["libraries"]), 1)
        self.assertIn("Matching payload", report["libraries"][0]["reason"])

    def test_incomplete_or_nonportable_installed_trees_need_builds(self):
        for case in ("digest", "missing", "unrecorded", "native", "hook", "signed", "no_record"):
            with self.subTest(case=case):
                payload = {"pkg/mod.py": b"1234", "pkg/data.csv": b"one,two\n"}
                if case == "native":
                    payload["pkg/extension.so"] = b"binary fixture"
                if case == "hook":
                    payload["pkg.pth"] = b"import pkg"
                _, files = distribution("pkg", files=payload)
                if case == "digest":
                    files["pkg/mod.py"] = b"4321"
                if case == "missing":
                    del files["pkg/data.csv"]
                if case == "unrecorded":
                    files["pkg/extra.py"] = b"1"
                if case == "signed":
                    files["pkg-1.4.0.dist-info/RECORD.jws"] = b"fixture"
                if case == "no_record":
                    del files["pkg-1.4.0.dist-info/RECORD"]
                report = self.assess({SITE + p: b for p, b in files.items()}, status=1)
                item = next(lib for lib in report["libraries"] if lib["kind"] == "installed")
                self.assertEqual(item["action"], "needs_build")
                self.assertTrue(item["reason"])

    def test_notebook_requires_offline_artifacts_for_runtime_dependencies_of_staged_wheels(self):
        name, package = distribution("reader", requires=("six>=1.15",))
        files = {name: zip_bytes(package)}
        self.assertEqual(self.assess(files, status=0)["status"], "ready")
        blocked = self.assess(files, "--library-scope", "notebook", status=1)
        self.assertIn("offline notebook installation of reader", " ".join(blocked["findings"]))
        wheel, contents = distribution("six", "1.16.0")
        ready = self.assess({**files, wheel: zip_bytes(contents)}, "--library-scope", "notebook", status=0)
        dependency = next(lib for lib in ready["libraries"] if lib["name"] == "six")
        self.assertEqual((dependency["provider"], dependency["notebook_installer_action"]), ("target_runtime", "reuse"))

    def test_native_wheel_uses_target_tags_and_requires_python(self):
        tag = "cp311-cp311-manylinux_2_17_x86_64"
        name, contents = distribution("fast", tag=tag, files={"fast/core.so": b"native fixture"})
        files = {name: zip_bytes(contents)}
        report = self.assess(files, status=1, target=False)
        self.assertEqual(report["libraries"][0]["action"], "review")
        for target_tag, expected in ((tag, "reuse"), (tag.replace("x86_64", "aarch64"), "needs_build")):
            self.target.write_text(json.dumps({"python_version": "3.11.9", "supported_tags": [target_tag]}))
            report = self.assess(files, status=0 if expected == "reuse" else 1)
            self.assertEqual(report["libraries"][0]["action"], expected)
        name, contents = distribution("future", python=">=3.12")
        report = self.assess({name: zip_bytes(contents)}, status=1)
        self.assertIn("Requires Python >=3.12", report["libraries"][0]["reason"])

    def test_native_installed_tree_can_use_matching_original_or_attested_runtime(self):
        tag = "cp311-cp311-manylinux_2_17_x86_64"
        name, package = distribution("fast", tag=tag, files={"fast/core.so": b"native fixture"})
        installed = {SITE + path: data for path, data in package.items()}
        self.target.write_text(json.dumps({"supported_tags": [tag]}))
        report = self.assess(installed, status=1)
        self.assertEqual(report["summary"]["needs_build"], 1)
        report = self.assess({**installed, name: zip_bytes(package)}, status=0)
        self.assertEqual(report["summary"]["reuse"], 1)
        self.assertEqual(report["libraries"][0]["provider"], "archive_wheel")
        self.target.write_text(json.dumps({"provided_packages": {"fast": "1.4.0"}}))
        report = self.assess(installed, status=0)
        self.assertEqual(report["libraries"][0]["provider"], "target_runtime")

    def test_native_wheel_with_shipped_bytecode_requires_an_identical_expanded_copy(self):
        tag = "cp311-cp311-manylinux_2_17_x86_64"
        self.target.write_text(json.dumps({"python_version": "3.11.18", "supported_tags": [tag]}))
        cache = "pkg/__pycache__/helper.cpython-311.pyc"
        name, files = distribution("pkg", tag=tag, files={"pkg/helper.py": b"value = 1\n", cache: b"shipped cache",
                                                          "pkg/helper.so": b"\x7fELFfixture"})
        contents = {SITE + k: v for k, v in files.items()}
        contents[name] = zip_bytes(files)
        report = self.assess(contents, "--library-scope", "notebook", status=0)
        self.assertEqual([(lib["provider"], lib["wheel"]) for lib in report["libraries"]], [("archive_wheel", name)])
        contents[SITE + cache] = b"different bytes"
        self.assertEqual(self.assess(contents, status=1)["status"], "needs_input")
        del contents[SITE + cache]
        self.assertEqual(self.assess(contents, status=1)["status"], "needs_input")

    def test_recompiled_shipped_bytecode_needs_the_original_wheel_and_verified_source(self):
        cache = "sample/__pycache__/core.cpython-311.pyc"
        source = "sample/core.py"
        record = "sample-1.4.0.dist-info/RECORD"
        payload = {source: b"VALUE = 1\n", cache: b"shipped cache"}
        name, files = distribution("sample", files=payload)
        installed = {SITE + path: data for path, data in files.items()}
        installed[SITE + cache] = b"locally regenerated cache"
        row = (cache + ",,\n").encode()
        for rows in (row + files[record], files[record] + row):
            with self.subTest(rows_start_with_cache=rows.startswith(row)):
                installed[SITE + record] = rows
                lib, = self.assess(installed, status=1)["libraries"]
                self.assertIn("regenerated bytecode", lib["reason"])
                lib, = self.assess({**installed, name: zip_bytes(files)}, status=0)["libraries"]
                self.assertEqual(lib["provider"], "archive_wheel")
        for other in ({source: payload[source]}, {**payload, cache: b"another cache"}):
            _, different = distribution("sample", files=other)
            self.assertEqual(self.assess({**installed, name: zip_bytes(different)}, status=1)["status"], "needs_input")
        del installed[SITE + source]
        self.assertEqual(self.assess({**installed, name: zip_bytes(files)}, status=1)["status"], "needs_input")

    def test_overlapping_import_files_and_different_runtime_versions_need_review(self):
        packages = {}
        for name in ("left", "right"):
            wheel, files = distribution(name, files={"shared.py": name.encode()})
            packages[wheel] = zip_bytes(files)
        report = self.assess(packages, status=1)
        self.assertEqual(report["summary"]["review"], 2)
        self.assertIn("shared.py", report["libraries"][0]["reason"])
        self.target.write_text('provided_packages: {left: "2.0"}\n')
        packages.pop(wheel)
        report = self.assess(packages, status=1)
        self.assertIn("Target provides left 2.0", report["libraries"][0]["reason"])

    def test_notebook_can_override_an_ordinary_provider_but_protects_the_spark_runtime(self):
        from df2aidp.parity import import_contract
        wheel, files = distribution("six", "1.17.0")
        consumer, contents = distribution("consumer", requires=["six==1.17.0"])
        archive = {wheel: zip_bytes(files), consumer: zip_bytes(contents)}
        self.assess(archive, status=1)
        plan = self.assess(archive, "--library-scope", "notebook", status=0)
        spec = import_contract(plan, {})["six"]
        self.assertEqual((plan["library_scope"], spec["version"], spec["runtime"]), ("notebook", "1.17.0", False))
        spark, files = distribution("pyspark", "1.0")
        blocked = self.assess({spark: zip_bytes(files)}, "--library-scope", "notebook", status=1)
        self.assertEqual(blocked["libraries"][0]["action"], "review")

    def test_vendored_wheel_in_installed_records_is_package_data(self):
        nested, nested_files = distribution("vendored")
        outer, files = distribution("parent", files={"parent/" + nested: zip_bytes(nested_files)})
        report = self.assess({SITE + path: data for path, data in files.items()}, status=0)
        self.assertEqual([lib["wheel"] for lib in report["libraries"]], [outer])

    def test_dependencies_follow_target_markers_and_transitive_extras(self):
        parent, first = distribution("one", requires=["two[fast]>=1", 'windows_only; sys_platform == "win32"'])
        child, second = distribution("two", requires=['native_tools>=2; extra == "fast"'], extras=["fast"])
        report = self.assess({parent: zip_bytes(first), child: zip_bytes(second)}, status=1)
        self.assertEqual(report["summary"]["reuse"], 2)
        self.assertEqual(len(report["findings"]), 1)
        self.assertIn("native_tools>=2", report["findings"][0])

    def test_input_rejection_and_unsupported_submissions(self):
        wheel, contents = distribution()
        data = zip_bytes(contents)
        report = self.assess({"./" + wheel: data}, status=0)
        self.assertEqual(report["libraries"][0]["path"], wheel)
        self.archive.write_bytes(zip_bytes({wheel: data, "./" + wheel: data}))
        result = self.cli("--application", self.app, "--archive", self.archive)
        self.assertEqual(result.returncode, 2)
        self.assertIn("duplicate", result.stderr)
        self.archive.write_bytes(zip_bytes({"../invalid.py": b"fixture"}))
        result = self.cli("--application", self.app, "--archive", self.archive)
        self.assertEqual(result.returncode, 2)
        self.assertIn("ZIP member", result.stderr)
        self.app.write_text(json.dumps({"language": "JAVA"}))
        result = self.cli("--application", self.app, "--format", "json")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout)["status"], "unsupported")
        run = self.root / "run.json"
        run.write_text(json.dumps({"language": "PYTHON", "applicationId": "some-other-app"}))
        result = self.cli("--application", self.app, "--run", run)
        self.assertEqual(result.returncode, 2)
        self.assertIn("applicationId", result.stderr)

    @unittest.skipUnless(os.name == "posix", "uses a POSIX fake OCI executable")
    def test_oci_read_path_uses_run_archive_and_object_name_as_one_argument(self):
        self.archive.write_bytes(zip_bytes({self.dates.name: self.dates.read_bytes()}))
        executable = self.root / "oci"
        executable.write_text(
            f"#!{sys.executable}\n"
            "import json, os, shutil, sys\n"
            "args = sys.argv[1:]\n"
            "with open('calls.jsonl', 'a') as f: f.write(json.dumps(args) + '\\n')\n"
            "if args[:3] == ['data-flow', 'run', 'get']:\n"
            "    print(json.dumps({'data': {'id':'r','language':'PYTHON','archive-uri':'oci://bucket@ns/a%20b.zip'}}))\n"
            "elif args[:3] == ['os', 'object', 'get']:\n"
            "    shutil.copyfile('archive.zip', args[args.index('--file') + 1])\n"
            "else: sys.exit(1)\n")
        executable.chmod(0o755)
        result = self.cli("--run-id", "r", "--target", self.target, "--region", "test-region", "--format", "json",
                          env={"PATH": str(self.root) + os.pathsep + os.environ["PATH"]})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["libraries"][0]["action"], "reuse")
        calls = [json.loads(line) for line in (self.root / "calls.jsonl").read_text().splitlines()]
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1][calls[1].index("--name") + 1], "a b.zip")
        self.assertIn("test-region", calls[1])

    @unittest.skipUnless(os.name == "posix", "uses a POSIX fake OCI executable")
    def test_multi_arch_fetches_only_the_measured_target_and_pins_its_bytes(self):
        amd = "oci://apps@ns/release/pkg_x86_64.zip"
        arm = "oci://apps@ns/release/pkg_aarch64.zip"
        self.app.write_text(json.dumps({"language": "PYTHON", "archiveUri": arm + "," + amd}))
        # The fake Object Storage CLI reads only the named object, just as the real CLI would.
        executable = self.root / "oci"
        executable.write_text(f"#!{sys.executable}\n"
                              "from pathlib import Path\nimport shutil, sys\n"
                              "a = sys.argv[1:]\nassert a[:3] == ['os', 'object', 'get']\n"
                              "name = a[a.index('--name') + 1]\n"
                              "with open('requested', 'a') as f: f.write(name + '\\n')\n"
                              "shutil.copyfile(Path(name).name, a[a.index('--file') + 1])\n")
        executable.chmod(0o755)
        for machine, arch, uri in (("x86_64", "amd64", amd), ("arm64", "arm64", arm)):
            with self.subTest(machine=machine):
                obj = self.root / uri.rsplit("/", 1)[1]
                obj.write_bytes(zip_bytes({"version.txt": f"build_platform=linux/{arch}\n".encode()}))
                self.target.write_text(json.dumps({"platform_machine": machine}))
                report = self.cli("--application", self.app, "--target", self.target, "--format", "json",
                                  env={"PATH": str(self.root) + os.pathsep + os.environ["PATH"]})
                self.assertEqual(report.returncode, 0, report.stdout + report.stderr)
                plan = json.loads(report.stdout)
                self.assertEqual(plan["source"]["archive_selection"],
                                 {"architecture": arch, "variants": {"amd64": amd, "arm64": arm}})
                self.assertEqual(plan["source"]["archive_uri"], uri)
                self.assertEqual(plan["archive"]["sha256"], hashlib.sha256(obj.read_bytes()).hexdigest())
        self.assertEqual((self.root / "requested").read_text().splitlines(),
                         ["release/pkg_x86_64.zip", "release/pkg_aarch64.zip"])

    def test_multi_arch_requires_a_target_an_unambiguous_pair_and_a_matching_manifest(self):
        amd, arm = "oci://apps@ns/archive_amd64.zip", "oci://apps@ns/archive_arm64.zip"
        self.app.write_text(json.dumps({"language": "PYTHON", "archiveUri": amd + "," + arm}))
        # No OCI executable is available. An unresolved selection must not attempt a fetch.
        result = self.cli("--application", self.app, "--format", "json", env={"PATH": str(self.root)})
        self.assertEqual(result.returncode, 1)
        self.assertIsNone(json.loads(result.stdout)["archive"])
        self.target.write_text('supported_tags: ["cp311-cp311-manylinux_2_17_x86_64"]')
        for contents in ({}, {"version.txt": b"build_platform=linux/arm64\n"},
                         {"version.txt": b"build_platform=linux/amd64\nbuild_platform=linux/arm64\n"}):
            result = self.assess(contents, status=1)
            self.assertEqual(result["source"]["archive_uri"], amd)
            self.assertEqual(result["archive"]["inspection"], "incomplete")
            self.assertIn("build_platform", result["findings"][0])
        for invalid in (amd + "," + amd, amd + ",oci://apps@ns/unknown.zip", amd + ",https://host/archive_arm64.zip",
                        amd + ",oci://apps@ns/pkg_arm64_amd64.zip"):
            self.app.write_text(json.dumps({"language": "PYTHON", "archiveUri": invalid}))
            result = self.cli("--application", self.app, "--target", self.target, "--format", "json",
                              env={"PATH": str(self.root)})
            self.assertEqual(result.returncode, 1)
            self.assertEqual(json.loads(result.stdout)["status"], "unsupported")

    def test_deployment_archive_requires_one_distinct_oci_zip_even_with_local_bytes(self):
        self.archive.write_bytes(zip_bytes({}))
        for uri in ("oci://apps@ns/default.zip", "https://example.test/model.zip", "oci://apps@ns/model.txt",
                    "oci://apps@ns/a.zip, oci://apps@ns/b.zip"):
            with self.subTest(uri=uri):
                result = self.cli("--application", self.app, "--archive", self.archive, "--deployment-archive-uri", uri)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_inspection_budget_preserves_archive_identity_and_blocks_apply(self):
        from unittest.mock import patch
        from df2aidp.archive import ArchiveBudget
        from df2aidp.artifacts import validate_plan
        from df2aidp.plan import build_plan, text_report
        from df2aidp.target import Target

        self.archive.write_bytes(zip_bytes({"payload.py": b"12345"}))
        with patch("df2aidp.plan.ArchiveBudget", return_value=ArchiveBudget(remaining_bytes=4)):
            plan = build_plan({}, Target.from_config({}), self.archive, [], [])
        self.assertEqual(plan["status"], "needs_input")
        self.assertEqual(plan["archive"], {"inspection": "incomplete",
                                         "sha256": hashlib.sha256(self.archive.read_bytes()).hexdigest()})
        self.assertTrue(any("5 bytes" in finding for finding in plan["findings"]))
        self.assertIn("compatibility is undetermined", text_report(plan))
        self.assertNotIn("Reuse (0)", text_report(plan))
        with self.assertRaisesRegex(ValueError, "needs_input"):
            validate_plan(plan)

    def test_multi_arch_run_override_and_reference_share_the_selected_branch(self):
        from types import SimpleNamespace
        from df2aidp.parity import reference_run

        amd, arm = "oci://apps@ns/python-x.zip", "oci://apps@ns/python-y.zip"
        app = {"id": "app", "language": "PYTHON", "fileUri": "oci://apps@ns/job.py",
               "configuration": {"spark.customer.archive.amd": amd, "spark.customer.archive.arm": arm}}
        self.app.write_text(json.dumps(app))
        self.target.write_text('platform_machine: AMD64')
        run = {"id": "run", "applicationId": "app", "language": "PYTHON", "fileUri": app["fileUri"],
               "lifecycleState": "SUCCEEDED", "archiveUri": amd}
        path = self.root / "run.json"
        path.write_text(json.dumps(run))
        plan = self.assess({"version.txt": b"build_platform=linux/amd64\r\n"}, "--run", path, status=0)
        self.assertEqual(plan["source"]["archive_selection"]["variants"], {"amd64": amd, "arm64": arm})
        options = SimpleNamespace(reference_run=path, reference_run_id=None)
        self.assertEqual(reference_run(options, plan["source"])[0]["id"], "run")
        path.write_text(json.dumps({**run, "archiveUri": arm}))
        with self.assertRaisesRegex(ValueError, "dependency archive"):
            reference_run(options, plan["source"])
        wrong = self.assess({}, "--run", path, status=1)
        self.assertIsNone(wrong["archive"])
        path.write_text(json.dumps({**run, "archiveUri": amd + "," + arm, "configuration": app["configuration"]}))
        with self.assertRaisesRegex(ValueError, "dependency archive"):
            reference_run(options, plan["source"])
