# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v1.0 as shown at
# https://oss.oracle.com/licenses/upl/
"""Offline tests: derivations and workbook building, no network, no OCI SDK.

    pip install pytest openpyxl
    python3 -m pytest tests/
"""
import importlib.util
import pathlib
import sys

_SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "aidp_cluster_inventory.py"
_spec = importlib.util.spec_from_file_location("inv", _SCRIPT)
inv = importlib.util.module_from_spec(_spec)
sys.modules["inv"] = inv
_spec.loader.exec_module(inv)

WS = {"displayName": "Analytics", "key": "ws-0001"}


def user_cluster(**over):
    """A USER Spark cluster in the live API's item shape (identifiers fake)."""
    c = {
        "displayName": "etl_cluster", "key": "cl-0001", "type": "USER",
        "state": "ACTIVE", "description": "nightly ETL",
        "createdByName": "user@example.com", "timeCreated": 1788467403685,
        "autoTerminationMinutes": 60,
        "clusterRuntimeConfig": {"sparkVersion": "3.5.0", "type": "SPARK"},
        "driverConfig": {"driverShape": "amd.generic",
                         "driverShapeConfig": {"ocpus": 2, "memoryInGBs": 16,
                                               "gpus": 0}},
        "workerConfig": {"workerShape": "amd.generic",
                         "workerShapeConfig": {"ocpus": 2, "memoryInGBs": 16,
                                               "gpus": 0},
                         "minWorkerCount": 1, "maxWorkerCount": 10},
    }
    c.update(over)
    return c


def test_amd_autoscaling_row():
    r = inv.derive_row(WS, user_cluster())
    assert r["Autoscaling"] == "Yes"
    assert r["Spark Slots / Worker"] == 4            # 2 OCPU x 2 vCPU (SMT)
    assert r["Max Nodes (w/ driver)"] == 11
    assert r["Max OCPUs"] == 22 and r["Max Mem (GB)"] == 176
    assert r["Max Spark Slots"] == 44
    # node = 2x67 + 16x3 = 182 units; min = 2 nodes, max = 11 nodes
    assert r["Est. USD/h (min scale)"] == 0.364
    assert r["Est. USD/h (max scale)"] == 2.002
    assert r["Created (UTC)"].startswith("2026-")


def test_arm_is_one_slot_per_ocpu_and_fixed_size_is_not_autoscaling():
    c = user_cluster()
    c["driverConfig"]["driverShape"] = "arm.generic"
    c["workerConfig"]["workerShape"] = "arm.generic"
    c["workerConfig"]["workerShapeConfig"]["ocpus"] = 4
    c["workerConfig"]["minWorkerCount"] = c["workerConfig"]["maxWorkerCount"] = 2
    r = inv.derive_row(WS, c)
    assert r["Autoscaling"] == "No"
    assert r["Spark Slots / Worker"] == 4            # 4 OCPU x 1 vCPU
    # driver 2x27+16x3=102, worker 4x27+16x3=156; 102+2x156=414 units
    assert r["Est. USD/h (max scale)"] == 0.414


def test_driver_only_cluster_is_handled():
    c = user_cluster(workerConfig=None, type="AI_COMPUTE")
    r = inv.derive_row(WS, c)
    assert r["Worker Shape"] is None and r["Autoscaling"] == ""
    assert r["Max Nodes (w/ driver)"] == 1
    assert r["Max OCPUs"] == 2
    assert r["Est. USD/h (max scale)"] == 0.182


def test_unknown_or_gpu_shape_gets_no_estimate_and_unknown_slots():
    c = user_cluster()
    for cfg, key in ((c["driverConfig"], "driver"), (c["workerConfig"], "worker")):
        cfg[f"{key}Shape"] = "nvidia.gpu"
        cfg[f"{key}ShapeConfig"]["gpus"] = 1
    r = inv.derive_row(WS, c)
    assert r["Spark Slots / Worker"] is None
    assert r["Est. USD/h (max scale)"] is None
    assert r["Max OCPUs"] == 22                      # structure still reported


def test_bad_timestamp_is_blank():
    assert inv.epoch_ms_to_utc(None) == ""
    assert inv.epoch_ms_to_utc("not-a-number") == ""


def test_workspace_summary_rolls_up_states_and_costs():
    rows = [inv.derive_row(WS, user_cluster()),
            inv.derive_row(WS, user_cluster(state="STOPPED", key="cl-0002")),
            inv.derive_row({"displayName": "Ops", "key": "ws-0002"},
                           user_cluster(state="FAILED", key="cl-0003"))]
    summary = {s["Workspace"]: s for s in inv.workspace_summary(rows)}
    a = summary["Analytics"]
    assert (a["Clusters"], a["Active"], a["Stopped"], a["Other"]) == (2, 1, 1, 0)
    assert a["Est. USD/h (max scale)"] == 4.004
    assert summary["Ops"]["Other"] == 1


def test_workbook_sheets_headers_and_rows(tmp_path):
    from openpyxl import load_workbook

    rows = [inv.derive_row(WS, user_cluster())]
    wb = inv.build_workbook(rows, ["workspace 'X' (ws-0009): HTTP 500"],
                            {"generated": "2026-01-01 00:00 UTC",
                             "instance": "ocid1...example", "region": "r",
                             "profile": "DEFAULT", "workspaces": 1})
    out = tmp_path / "t.xlsx"
    wb.save(out)
    wb2 = load_workbook(out)
    assert wb2.sheetnames == ["Clusters", "Workspaces", "Info"]
    assert [c.value for c in wb2["Clusters"][1]] == inv.COLUMNS
    assert wb2["Clusters"].max_row == 2
    assert "Clusters" in wb2["Clusters"].tables          # native Excel table
    assert "Workspaces" in wb2["Workspaces"].tables
    cost_col = inv.COLUMNS.index("Est. USD/h (max scale)") + 1
    assert wb2["Clusters"].cell(2, cost_col).number_format == "0.000"
    info = [(r[0].value, r[1].value) for r in wb2["Info"].iter_rows(min_row=2)]
    assert ("Errors", 1) in info
