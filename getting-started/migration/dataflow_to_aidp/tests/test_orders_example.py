"""Run the public example against the planner and the wheels apply would stage."""

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

import yaml

from df2aidp.__main__ import main
from df2aidp.artifacts import prepare_wheels, validate_plan
from df2aidp.parity import import_contract, output_bindings


EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "orders"


class OrdersExampleTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.work = Path(temporary.name)
        self.archive = self.work / "archive.zip"
        self.builder = [sys.executable, str(EXAMPLE / "build_archive.py"), str(self.archive)]
        self.digest = subprocess.check_output(self.builder, text=True)

    def test_archive_can_be_rebuilt_without_overwriting_another_file(self):
        original = self.archive.read_bytes()
        self.archive.unlink()
        self.assertEqual(subprocess.check_output(self.builder, text=True), self.digest)
        self.assertEqual(self.archive.read_bytes(), original)
        self.assertEqual(subprocess.check_output(self.builder, text=True), self.digest)
        self.archive.write_bytes(b"another archive")
        result = subprocess.run(self.builder, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Choose a new output path", result.stderr)
        self.assertEqual(self.archive.read_bytes(), b"another archive")

    def test_plan_and_use_the_example_wheels_in_both_scopes(self):
        case = yaml.safe_load((EXAMPLE / "parity.yaml").read_text())
        run = json.loads((EXAMPLE / "run.json").read_text())["data"]
        rows = [json.loads(line) for line in (EXAMPLE / "input.jsonl").read_text().splitlines()]
        for scope in ("cluster", "notebook"):
            with self.subTest(scope=scope):
                output = self.work / scope
                with redirect_stdout(io.StringIO()):
                    status = main(["plan", "--run", str(EXAMPLE / "run.json"),
                                   "--script", str(EXAMPLE / "orders.py"), "--archive", str(self.archive),
                                   "--target", str(EXAMPLE / "target.yaml"), "--library-scope", scope,
                                   "--out", str(output)])
                self.assertEqual(status, 0)
                plan = json.loads((output / "plan.json").read_text())
                target = validate_plan(plan)
                self.assertEqual(plan.get("library_scope", "cluster"), scope)
                decisions = {item["name"]: item["action"] for item in plan["libraries"]}
                self.assertEqual(decisions, {"sample-pricing": "reconstruct", "sample-units": "reuse"})
                wheels, _ = prepare_wheels(plan, self.archive, target, output)
                imports = import_contract(plan, case)
                self.assertEqual({name: item["modules"] for name, item in imports.items()}, case["imports"])
                paths = [str(wheel.path) for wheel in wheels.values()]
                with patch.object(sys, "path", paths + sys.path), patch.dict(sys.modules):
                    pricing = import_module("sample_pricing")
                    units = import_module("sample_units")
                    self.assertEqual(Path(pricing.__file__).parent, wheels["sample-pricing"].path)
                    self.assertEqual(Path(units.__file__).parent, wheels["sample-units"].path)
                    totals = [(row["order_id"], pricing.total_cents(row["quantity"], row["unit_price_cents"]))
                              for row in rows]
                self.assertEqual(totals, [("A", 250), ("B", 120), ("B", 120)])
                replay, outputs = output_bindings(case, run["arguments"], scope)
                self.assertEqual(replay[:3], run["arguments"][:3])
                self.assertEqual(replay[3], f"{case['test_root']}/{scope}/orders")
                self.assertEqual(outputs[0]["test"], replay[3])
                self.assertEqual(outputs[0]["reference"], run["arguments"][3])
