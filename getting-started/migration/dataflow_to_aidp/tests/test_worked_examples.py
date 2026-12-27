"""Keep the public workload scripts, expected rows and archive inventories in sync."""

import ast
import hashlib
from importlib.machinery import PathFinder
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile

from df2aidp.parity import import_contract, output_bindings


SAMPLE = Path(__file__).resolve().parents[1]
EXAMPLES = SAMPLE / "examples"
CASES = json.loads((EXAMPLES / "workloads.json").read_text())
RELEASES = json.loads((EXAMPLES / "public-releases.json").read_text())
COUNTS = {"numpy-1.26.4": 4, "numpy-2.2.6": 4, "csv-to-parquet": 100,
          "random-forest": 4, "graphframes": 4, "success": 6}


class WorkedExamplesTests(unittest.TestCase):
    def test_example_directory_names_leave_dependency_imports_to_the_environment(self):
        # spark-submit puts the directory of the driver script first on sys.path.
        roots = {module.split(".")[0] for case in CASES.values() for modules in case["imports"].values()
                 for module in modules}
        for root in roots:
            with self.subTest(module=root):
                self.assertIsNone(PathFinder.find_spec(root, [str(EXAMPLES)]))

    def test_sample_index_points_to_each_script_and_matching_inventory(self):
        index = (EXAMPLES / "README.md").read_text()
        self.assertEqual(CASES.keys(), COUNTS.keys())
        for name, spec in CASES.items():
            with self.subTest(case=name):
                script = EXAMPLES / spec["script"]
                inventory = (EXAMPLES / spec["inventory"]).read_text()
                self.assertIn("(" + spec["script"] + ")", index)
                self.assertIn("(" + spec["inventory"] + ")", index)
                self.assertIn(spec["inventory_sha256"], inventory)
                self.assertIn(f"{spec['inventory_members']:,}", inventory)
                header = ast.get_docstring(ast.parse(script.read_text()))
                self.assertIn("(" + Path(spec["inventory"]).name + ")", header)
                rows = [json.loads(line) for line in (EXAMPLES / spec["expected"]).read_text().splitlines()]
                self.assertEqual(len(rows), COUNTS[name])
                self.assertTrue((EXAMPLES / spec["input"]).is_file())

    def test_incorrect_cached_wheel_cannot_publish_an_archive(self):
        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp)
            (cache / RELEASES["numpy==1.26.4"]["filename"]).write_bytes(b"different wheel")
            out = cache / "case"
            run = subprocess.run([sys.executable, str(EXAMPLES / "prepare.py"), "numpy-1.26.4",
                                  "--assets", tmp, "--offline", "--out", str(out)], capture_output=True, text=True)
            self.assertNotEqual(run.returncode, 0)
            self.assertIn("differ from the release hash", run.stderr)
            self.assertFalse(out.exists())

    @unittest.skipUnless(os.environ.get("DF2AIDP_SAMPLE_CACHE"), "Set DF2AIDP_SAMPLE_CACHE to test pinned release ZIPs")
    def test_build_and_plan_all_pinned_archives(self):
        actions = {"numpy-1.26.4": (1, 0), "numpy-2.2.6": (1, 0), "csv-to-parquet": (3, 4),
                   "random-forest": (1, 1), "graphframes": (1, 1), "success": (2, 8)}
        for name, spec in CASES.items():
            with self.subTest(case=name), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "case"
                subprocess.run([sys.executable, str(EXAMPLES / "prepare.py"), name, "--assets",
                                os.environ["DF2AIDP_SAMPLE_CACHE"], "--offline", "--out", str(out)], check=True,
                               stdout=subprocess.DEVNULL)
                with ZipFile(out / "archive.zip") as archive:
                    paths = sorted(archive.namelist())
                listing = (out / "archive-contents.txt").read_bytes()
                self.assertEqual(paths, listing.decode().splitlines())
                self.assertEqual(len(paths), spec["inventory_members"])
                self.assertEqual(hashlib.sha256(listing).hexdigest(), spec["inventory_sha256"])
                self.assertNotIn(Path(spec["script"]).name, paths)
                originals = {RELEASES[key]["filename"] for key in spec["packages"]
                             if not RELEASES[key]["filename"].endswith("-none-any.whl")}
                self.assertEqual({Path(p).name for p in paths if p.startswith("python/lib/user/")}, originals)
                subprocess.run([sys.executable, "-m", "df2aidp", "plan", "--run", str(out / "run.json"),
                                "--script", str(EXAMPLES / spec["script"]), "--archive", str(out / "archive.zip"),
                                "--target", str(out / "target.json"), "--library-scope", "notebook",
                                "--out", str(out / "plan")], cwd=SAMPLE, check=True, stdout=subprocess.DEVNULL)
                plan = json.loads((out / "plan" / "plan.json").read_text())
                self.assertEqual(plan["status"], "ready")
                self.assertEqual((plan["summary"]["reuse"], plan["summary"]["reconstruct"]), actions[name])
                parity = json.loads((out / "parity.json").read_text())
                probes = import_contract(plan, parity)
                self.assertEqual({n.lower(): modules for n, modules in spec["imports"].items()},
                                 {n: probe["modules"] for n, probe in probes.items()})
                args = json.loads((out / "run.json").read_text())["data"]["arguments"]
                replay, outputs = output_bindings(parity, args, "sample")
                self.assertEqual(replay[3], outputs[0]["test"])
                self.assertNotEqual(replay[3], args[3])
