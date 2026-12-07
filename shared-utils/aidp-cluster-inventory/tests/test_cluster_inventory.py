# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v1.0 as shown at
# https://oss.oracle.com/licenses/upl/
"""Offline tests: derivations, workbook building, pagination/retry and main()
exit codes — no network, no OCI SDK.

    pip install pytest openpyxl
    python3 -m pytest tests/
"""
import importlib.util
import pathlib
import sys

import pytest

_SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "aidp_cluster_inventory.py"
_spec = importlib.util.spec_from_file_location("inv", _SCRIPT)
inv = importlib.util.module_from_spec(_spec)
sys.modules["inv"] = inv
_spec.loader.exec_module(inv)

WS = {"displayName": "Analytics", "key": "ws-0001"}
META = {"generated": "2026-01-01 00:00 UTC", "instance": "ocid1...example",
        "region": "r", "profile": "DEFAULT", "auth": "api_key"}


@pytest.fixture(autouse=True)
def pinned_rates(monkeypatch):
    """Pin the pricing inputs so the suite still passes after a user edits the
    rates at the top of the script (the README tells them to)."""
    monkeypatch.setattr(inv, "INCLUDE_COST_ESTIMATE", True)
    monkeypatch.setattr(inv, "RATE_PER_OCPU_HOUR",
                        {"arm": 27, "amd": 67, "intel": 87})
    monkeypatch.setattr(inv, "RATE_PER_MEMORY_GB_HOUR", 3)
    monkeypatch.setattr(inv, "RATE_PER_GPU_HOUR", 4110)
    monkeypatch.setattr(inv, "USD_PER_AIDP_UNIT", 0.001)
    monkeypatch.setattr(inv, "VCPU_PER_OCPU", {"arm": 1, "amd": 2, "intel": 2})


def user_cluster(**over):
    """A USER Spark cluster in the live API's item shape (identifiers fake)."""
    c = {
        "displayName": "etl_cluster", "key": "cl-0001", "type": "USER",
        "state": "ACTIVE", "description": "nightly ETL",
        "createdByName": "user@example.com", "timeCreated": 1788467403685,
        "autoTerminationMinutes": 60, "replicaConfig": None,
        "activeClusterResources": {"activeExecutorCount": 2.0,
                                   "activeCores": 8.0,
                                   "activeMemoryInGBs": 64.0},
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


# ------------------------------------------------------------- derivations

def test_amd_autoscaling_row():
    r = inv.derive_row(WS, user_cluster())
    assert r["Autoscaling"] == "Yes"
    assert r["Spark Slots / Worker"] == 4            # 2 OCPU x 2 vCPU (SMT)
    assert r["Max Nodes (w/ driver)"] == 11
    assert r["Max OCPUs"] == 22 and r["Max Mem (GB)"] == 176
    assert r["Max vCPUs (w/ driver)"] == 44
    assert (r["Active Executors"], r["Active Cores"]) == (2, 8)
    # node = 2x67 + 16x3 = 182 units; min = 2 nodes, max = 11 nodes
    assert r["Est. USD/h (min scale)"] == 0.364
    assert r["Est. USD/h (max scale)"] == 2.002
    assert r["Auto-Term (min)"] == 60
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


def test_mixed_families_compute_vcpus_per_node():
    c = user_cluster()
    c["driverConfig"]["driverShape"] = "arm.generic"     # 2 OCPU -> 2 vCPUs
    c["workerConfig"]["workerShapeConfig"]["ocpus"] = 8  # amd -> 16 vCPUs
    c["workerConfig"]["minWorkerCount"] = c["workerConfig"]["maxWorkerCount"] = 4
    r = inv.derive_row(WS, c)
    assert r["Spark Slots / Worker"] == 16
    assert r["Max vCPUs (w/ driver)"] == 2 * 1 + 4 * 16  # 66, per node
    # cost per node family: driver 2x27+16x3=102; worker 8x67+16x3=584
    assert r["Est. USD/h (max scale)"] == round((102 + 4 * 584) * 0.001, 4)


def test_unknown_worker_shape_gives_unknown_slots_and_cost():
    c = user_cluster()
    c["workerConfig"]["workerShape"] = "mystery.shape"
    r = inv.derive_row(WS, c)
    assert r["Spark Slots / Worker"] is None
    assert r["Max vCPUs (w/ driver)"] is None            # no borrowed factor
    assert r["Est. USD/h (max scale)"] is None
    assert r["Max OCPUs"] == 22                          # structure still there


def test_gpu_cluster_is_estimated_from_gpu_rate():
    c = user_cluster()
    for cfg, key in ((c["driverConfig"], "driver"), (c["workerConfig"], "worker")):
        cfg[f"{key}Shape"] = "nvidia.gpu"
        cfg[f"{key}ShapeConfig"]["gpus"] = 1
    c["workerConfig"]["minWorkerCount"] = c["workerConfig"]["maxWorkerCount"] = 2
    r = inv.derive_row(WS, c)
    assert r["Spark Slots / Worker"] is None             # vCPUs unknown
    # 3 nodes x 1 GPU x 4110 units (CPU/memory included in the GPU rate)
    assert r["Est. USD/h (max scale)"] == 12.33


def test_driver_only_cluster_is_handled():
    c = user_cluster(workerConfig=None, type="AI_COMPUTE",
                     replicaConfig={"minReplicaCount": 1,
                                    "maxReplicaCount": 3})
    r = inv.derive_row(WS, c)
    assert r["Worker Shape"] is None and r["Autoscaling"] == ""
    assert r["Max Nodes (w/ driver)"] == 1
    assert r["Max vCPUs (w/ driver)"] == 4               # amd driver, 2 OCPU
    assert r["Replicas"] == "1-3"                        # reported, not summed
    assert r["Est. USD/h (max scale)"] == 0.182


def test_timestamps_epoch_millis_and_iso():
    assert inv.to_utc(1788467403685).startswith("2026-")
    assert inv.to_utc("2026-02-12T16:44:35.037Z") == "2026-02-12 16:44"
    assert inv.to_utc(None) == ""
    assert inv.to_utc("not-a-date") == ""


def test_cost_columns_dropped_when_estimate_disabled(monkeypatch):
    monkeypatch.setattr(inv, "INCLUDE_COST_ESTIMATE", False)
    assert all("USD/h" not in c for c in inv.active_columns())
    summary = inv.workspace_summary([inv.derive_row(WS, user_cluster())], [WS])
    assert "Est. USD/h (max scale)" not in summary[0]


# ------------------------------------------------------- workspace summary

def test_summary_includes_empty_and_failed_workspaces_and_partial_costs():
    ws2 = {"displayName": "Empty", "key": "ws-0002"}
    ws3 = {"displayName": "Broken", "key": "ws-0003"}
    gpu = user_cluster(key="cl-0002", state="STOPPED")
    gpu["driverConfig"]["driverShape"] = "nvidia.gpu"
    gpu["driverConfig"]["driverShapeConfig"]["gpus"] = 0   # unknown: no gpus,
    gpu["driverConfig"]["driverShapeConfig"]["ocpus"] = None  # no ocpus
    gpu["workerConfig"] = None
    rows = [inv.derive_row(WS, user_cluster()), inv.derive_row(WS, gpu)]
    summary = {s["Workspace"]: s
               for s in inv.workspace_summary(rows, [WS, ws2, ws3],
                                              failed_keys={"ws-0003"})}
    a = summary["Analytics"]
    assert (a["Clusters"], a["Active"], a["Stopped"]) == (2, 1, 1)
    # the un-estimable cluster is counted, not silently added as 0
    assert a["Est. USD/h (max scale)"] == 2.002
    assert a["Clusters w/o Estimate"] == 1
    assert summary["Empty"]["Clusters"] == 0
    assert summary["Empty"]["Est. USD/h (max scale)"] is None   # blank, not 0
    assert summary["Broken"]["Status"] == "cluster list FAILED"
    assert len(summary) == 3


# ------------------------------------------------------------ Excel output

def test_workbook_sheets_headers_and_rows(tmp_path):
    from openpyxl import load_workbook

    rows = [inv.derive_row(WS, user_cluster())]
    wb = inv.build_workbook(rows, [WS], set(),
                            ["workspace 'X' (ws-0009): HTTP 500"],
                            ["cluster 'y' in 'X': detail fetch failed"], META)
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
    assert ("Errors", 1) in info and ("Warnings", 1) in info
    assert any(f == "Rates used" for f, _ in info)       # auditable estimate


def test_service_text_is_never_written_as_a_formula(tmp_path):
    from openpyxl import load_workbook

    hostile = user_cluster(displayName="=1+1",
                           description="=== nightly ===\x00ctl",
                           createdByName="=cmd|' /C calc'!A0")
    wb = inv.build_workbook([inv.derive_row(WS, hostile)], [WS], set(), [],
                            [], META)
    out = tmp_path / "t.xlsx"
    wb.save(out)
    ws = load_workbook(out)["Clusters"]
    name_col = inv.COLUMNS.index("Cluster") + 1
    desc_col = inv.COLUMNS.index("Description") + 1
    assert ws.cell(2, name_col).value == "=1+1"
    assert ws.cell(2, name_col).data_type == "s"         # literal text, not f
    assert ws.cell(2, desc_col).value == "=== nightly ===ctl"  # \x00 stripped
    assert ws.cell(2, desc_col).data_type == "s"


# --------------------------------------------------- HTTP layer and main()

class FakeResponse:
    def __init__(self, status=200, body=None, headers=None, text=""):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = text

    def json(self):
        return self._body


def test_get_paged_follows_opc_next_page(monkeypatch):
    pages = {None: FakeResponse(body={"items": [{"k": 1}]},
                                headers={"opc-next-page": "t2"}),
             "t2": FakeResponse(body={"items": [{"k": 2}]})}
    monkeypatch.setattr(inv, "_http_get",
                        lambda url, signer, params=None:
                        pages[(params or {}).get("page")])
    assert inv.get_paged(None, "https://x", "/workspaces") == [{"k": 1},
                                                               {"k": 2}]


def test_http_get_retries_429_with_retry_after_then_succeeds(monkeypatch):
    calls = {"n": 0}

    def fake_get(url, auth=None, params=None, timeout=None):
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeResponse(status=429, headers={"Retry-After": "0"})
        return FakeResponse(body={"items": []})

    monkeypatch.setitem(sys.modules, "requests", _fake_requests(fake_get))
    assert inv._http_get("https://x/y", None).json() == {"items": []}
    assert calls["n"] == 2


def test_http_get_gives_up_after_retries(monkeypatch):
    monkeypatch.setattr(inv, "BACKOFF_S", 0)
    monkeypatch.setitem(sys.modules, "requests", _fake_requests(
        lambda url, auth=None, params=None, timeout=None:
        FakeResponse(status=503, text="busy")))
    with pytest.raises(RuntimeError, match="HTTP 503"):
        inv._http_get("https://x/y", None)


def _fake_requests(get):
    import types

    mod = types.SimpleNamespace(get=get)
    mod.RequestException = Exception
    return mod


def _wire_main(monkeypatch, tmp_path, cluster_lists):
    """Point main() at fake transport: cluster_lists maps ws key -> items or
    an Exception to raise."""
    monkeypatch.setattr(inv, "AIDP_INSTANCE_OCID", "ocid1.aidataplatform.ok")
    monkeypatch.setattr(inv, "REGION", "r1")
    monkeypatch.setattr(inv, "OUTPUT_XLSX", str(tmp_path / "out.xlsx"))
    monkeypatch.setattr(inv, "FETCH_CLUSTER_DETAILS", False)
    monkeypatch.setattr(inv, "build_signer",
                        lambda profile: (None, "r1", "api_key"))
    # keep the suite runnable without the real requests package
    monkeypatch.setitem(sys.modules, "requests", _fake_requests(
        lambda *a, **k: FakeResponse()))

    def fake_paged(signer, base, path):
        if path == "/workspaces":
            return [{"displayName": f"W{k}", "key": k}
                    for k in cluster_lists]
        key = path.split("/")[2]
        result = cluster_lists[key]
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(inv, "get_paged", fake_paged)


def test_main_exit_2_when_one_workspace_fails(monkeypatch, tmp_path):
    _wire_main(monkeypatch, tmp_path,
               {"ws-a": [user_cluster()], "ws-b": RuntimeError("HTTP 500")})
    assert inv.main() == 2
    assert (tmp_path / "out.xlsx").exists()              # workbook still saved


def test_main_exit_0_and_filter_no_match_exit_1(monkeypatch, tmp_path):
    _wire_main(monkeypatch, tmp_path, {"ws-a": [user_cluster()]})
    assert inv.main() == 0
    monkeypatch.setattr(inv, "WORKSPACE_FILTER", ["does-not-exist"])
    assert inv.main() == 1
