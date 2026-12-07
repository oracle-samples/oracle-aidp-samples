# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v1.0 as shown at
# https://oss.oracle.com/licenses/upl/
"""Offline tests: derivations, workbook building, signer selection, the HTTP
layer and main() exit codes — no network and no OCI SDK required.

    pip install pytest openpyxl
    python3 -m pytest tests/
"""
import importlib.util
import pathlib
import sys
import types

import pytest

_SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "aidp_cluster_inventory.py"
_spec = importlib.util.spec_from_file_location("inv", _SCRIPT)
inv = importlib.util.module_from_spec(_spec)
sys.modules["inv"] = inv
_spec.loader.exec_module(inv)

WS = {"displayName": "Analytics", "key": "ws-0001"}
META = {"generated": "2026-01-01 00:00 UTC", "instance": "ocid1...example",
        "region": "r", "profile": "DEFAULT", "auth": "api_key",
        "details": "1 of 1"}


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
    """A USER Spark cluster in the live LIST item shape (identifiers fake).
    Deliberately WITHOUT autoTerminationMinutes: live, the list omits it and
    only the per-cluster GET carries it."""
    c = {
        "displayName": "etl_cluster", "key": "cl-0001", "type": "USER",
        "state": "ACTIVE", "description": "nightly ETL",
        "createdByName": "user@example.com", "timeCreated": 1788467403685,
        "replicaConfig": None,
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
    assert r["Auto-Term (min)"] is None              # list items omit it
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


def test_fixed_worker_count_when_max_is_omitted():
    # Per the REST reference, maxWorkerCount present = auto-scaled; min alone
    # is a fixed-size cluster, not a driver-only one.
    c = user_cluster()
    c["workerConfig"]["minWorkerCount"] = 4
    c["workerConfig"]["maxWorkerCount"] = None
    r = inv.derive_row(WS, c)
    assert r["Autoscaling"] == "No"
    assert r["Max Nodes (w/ driver)"] == 5
    assert r["Max OCPUs"] == 10
    assert r["Est. USD/h (min scale)"] == r["Est. USD/h (max scale)"] == 0.91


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
    assert r["Max OCPUs"] == 22                          # sizes are known


def test_unknown_worker_size_blanks_totals_instead_of_partial_sums():
    c = user_cluster()
    c["workerConfig"]["workerShapeConfig"]["ocpus"] = None
    c["workerConfig"]["workerShapeConfig"]["memoryInGBs"] = None
    r = inv.derive_row(WS, c)
    assert r["Max Nodes (w/ driver)"] == 11              # counts are known
    assert r["Max OCPUs"] is None                        # not driver-only 2
    assert r["Max Mem (GB)"] is None
    assert r["Est. USD/h (max scale)"] is None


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


def test_replicas_scale_sizing_but_blank_the_estimate():
    # AI Compute: REST fields are minReplica / maxReplica, sizing is per
    # replica; replica PRICING is not public, so the estimate stays blank.
    c = user_cluster(workerConfig=None, type="AI_COMPUTE",
                     replicaConfig={"minReplica": 1, "maxReplica": 3})
    r = inv.derive_row(WS, c)
    assert r["Replicas"] == "1-3"
    assert r["Max Nodes (w/ driver)"] == 3
    assert r["Max OCPUs"] == 6 and r["Max Mem (GB)"] == 48
    assert r["Max vCPUs (w/ driver)"] == 12              # amd 2 OCPU x 2 x 3
    assert r["Est. USD/h (max scale)"] is None
    assert r["Est. USD/h (min scale)"] is None


def test_fixed_replicas_and_single_replica():
    fixed = inv.derive_row(WS, user_cluster(
        workerConfig=None, type="AI_COMPUTE",
        replicaConfig={"minReplica": 2, "maxReplica": 2}))
    assert fixed["Replicas"] == 2
    assert fixed["Max Nodes (w/ driver)"] == 2
    assert fixed["Est. USD/h (max scale)"] is None       # >1 replica
    single = inv.derive_row(WS, user_cluster(
        workerConfig=None, type="AI_COMPUTE",
        replicaConfig={"minReplica": 1, "maxReplica": 1}))
    assert single["Replicas"] == 1
    assert single["Est. USD/h (max scale)"] == 0.182     # one driver node


def test_driver_only_cluster_without_replica_config():
    r = inv.derive_row(WS, user_cluster(workerConfig=None, type="AI_COMPUTE"))
    assert r["Worker Shape"] is None and r["Autoscaling"] == ""
    assert r["Replicas"] is None                         # default: 1, unstated
    assert r["Max Nodes (w/ driver)"] == 1
    assert r["Max vCPUs (w/ driver)"] == 4
    assert r["Est. USD/h (max scale)"] == 0.182


def test_detail_fetch_failure_marks_the_cell():
    r = inv.derive_row(WS, user_cluster(_detailFailed=True))
    assert r["Auto-Term (min)"] == "?"
    r = inv.derive_row(WS, user_cluster(autoTerminationMinutes=60,
                                        _detailFailed=True))
    assert r["Auto-Term (min)"] == 60                    # value beats marker


def test_timestamps_epoch_millis_and_iso():
    assert inv.to_utc(1788467403685).startswith("2026-")
    assert inv.to_utc("2026-02-12T16:44:35.037Z") == "2026-02-12 16:44"
    assert inv.to_utc(None) == ""
    assert inv.to_utc("not-a-date") == ""


def test_unpriced_family_is_skipped_not_a_crash(monkeypatch):
    monkeypatch.setattr(inv, "VCPU_PER_OCPU",
                        {"arm": 1, "amd": 2, "intel": 2, "newfam": 2})
    c = user_cluster()
    c["workerConfig"]["workerShape"] = "newfam.generic"
    r = inv.derive_row(WS, c)                            # no KeyError
    assert r["Spark Slots / Worker"] == 4
    assert r["Est. USD/h (max scale)"] is None           # no rate, no guess


def test_cost_columns_dropped_when_estimate_disabled(monkeypatch):
    monkeypatch.setattr(inv, "INCLUDE_COST_ESTIMATE", False)
    assert all("USD/h" not in c for c in inv.active_columns())
    summary = inv.workspace_summary([inv.derive_row(WS, user_cluster())], [WS])
    assert "Est. USD/h (max scale)" not in summary[0]


# ------------------------------------------------------- workspace summary

def test_summary_sums_costs_and_counts_states():
    rows = [inv.derive_row(WS, user_cluster()),
            inv.derive_row(WS, user_cluster(state="STOPPED", key="cl-0002")),
            inv.derive_row(WS, user_cluster(state="FAILED", key="cl-0003"))]
    s = inv.workspace_summary(rows, [WS])[0]
    assert (s["Clusters"], s["Active"], s["Stopped"], s["Other"]) == (3, 1, 1, 1)
    assert s["Est. USD/h (max scale)"] == round(3 * 2.002, 4)
    assert s["Max OCPUs"] == 66
    assert s["Clusters w/o Estimate"] == 0


def test_summary_counts_unknowns_and_flags_failed_and_empty_workspaces():
    ws2 = {"displayName": "Empty", "key": "ws-0002"}
    ws3 = {"displayName": "Broken", "key": "ws-0003"}
    unsized = user_cluster(key="cl-0002", state="STOPPED")
    unsized["workerConfig"]["workerShapeConfig"]["ocpus"] = None
    rows = [inv.derive_row(WS, user_cluster()), inv.derive_row(WS, unsized)]
    summary = {s["Workspace"]: s
               for s in inv.workspace_summary(rows, [WS, ws2, ws3],
                                              failed_keys={"ws-0003"})}
    a = summary["Analytics"]
    assert a["Max OCPUs"] == 22                          # known cluster only
    assert a["Clusters w/ Unknown Size"] == 1
    assert a["Est. USD/h (max scale)"] == 2.002
    assert a["Clusters w/o Estimate"] == 1               # unsized has no cost
    assert summary["Empty"]["Clusters"] == 0
    assert summary["Empty"]["Max OCPUs"] is None         # blank, not 0
    broken = summary["Broken"]
    assert broken["Status"] == "cluster list FAILED"
    assert broken["Clusters"] is None                    # no numbers at all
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
    assert ("Cluster details fetched", "1 of 1") in info
    assert any(f == "Rates used" for f, _ in info)       # auditable estimate


def test_service_text_is_never_written_as_formula_or_error(tmp_path):
    from openpyxl import load_workbook

    hostile = user_cluster(displayName="=1+1",
                           description="=== nightly ===\x00ctl",
                           createdByName="#N/A")
    wb = inv.build_workbook([inv.derive_row(WS, hostile)], [WS], set(), [],
                            [], META)
    out = tmp_path / "t.xlsx"
    wb.save(out)
    ws = load_workbook(out)["Clusters"]
    cell = ws.cell(2, inv.COLUMNS.index("Cluster") + 1)
    assert (cell.value, cell.data_type) == ("=1+1", "s")  # text, not formula
    cell = ws.cell(2, inv.COLUMNS.index("Description") + 1)
    assert (cell.value, cell.data_type) == ("=== nightly ===ctl", "s")
    cell = ws.cell(2, inv.COLUMNS.index("Created By") + 1)
    assert (cell.value, cell.data_type) == ("#N/A", "s")  # text, not error


# ------------------------------------------------------- signer selection

def _fake_oci(cfg, created):
    class Signer:
        def __init__(self, **kw):
            created["api_key"] = kw

    class STS:
        def __init__(self, token, key):
            created["sts"] = (token, key)

    return types.SimpleNamespace(
        config=types.SimpleNamespace(from_file=lambda profile_name: cfg),
        signer=types.SimpleNamespace(
            Signer=Signer,
            load_private_key_from_file=lambda path, pp: "PK"),
        auth=types.SimpleNamespace(
            signers=types.SimpleNamespace(SecurityTokenSigner=STS)))


def test_build_signer_auto_picks_session_token(monkeypatch, tmp_path):
    token = tmp_path / "token"
    token.write_text("tok123\n")
    cfg = {"region": "r1", "security_token_file": str(token),
           "key_file": str(tmp_path / "k.pem")}
    created = {}
    monkeypatch.setitem(sys.modules, "oci", _fake_oci(cfg, created))
    monkeypatch.setattr(inv, "AUTH", "")
    _, region, mode = inv.build_signer("P")
    assert (region, mode) == ("r1", "security_token")
    assert created["sts"] == ("tok123", "PK")


def test_build_signer_auth_api_key_ignores_inherited_token(monkeypatch, tmp_path):
    cfg = {"region": "r1", "security_token_file": str(tmp_path / "stale"),
           "tenancy": "t", "user": "u", "fingerprint": "f",
           "key_file": "~/k.pem"}
    created = {}
    monkeypatch.setitem(sys.modules, "oci", _fake_oci(cfg, created))
    monkeypatch.setattr(inv, "AUTH", "api_key")
    _, _, mode = inv.build_signer("P")
    assert mode == "api_key" and "sts" not in created
    assert "~" not in created["api_key"]["private_key_file_location"]


def test_build_signer_rejects_unknown_auth(monkeypatch):
    monkeypatch.setitem(sys.modules, "oci", _fake_oci({"region": "r"}, {}))
    monkeypatch.setattr(inv, "AUTH", "bogus")
    with pytest.raises(ValueError, match="AUTH"):
        inv.build_signer("P")


# --------------------------------------------------- HTTP layer and main()

class FakeResponse:
    def __init__(self, status=200, body=None, headers=None, text=""):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = text

    def json(self):
        return self._body


def _fake_requests(get):
    mod = types.SimpleNamespace(get=get)
    mod.RequestException = Exception
    return mod


def test_get_paged_follows_opc_next_page_and_stops_on_repeat(monkeypatch):
    pages = {None: FakeResponse(body={"items": [{"k": 1}]},
                                headers={"opc-next-page": "t2"}),
             "t2": FakeResponse(body={"items": [{"k": 2}]},
                                headers={"opc-next-page": "t2"})}  # repeated
    monkeypatch.setattr(inv, "_http_get",
                        lambda url, signer, params=None:
                        pages[(params or {}).get("page")])
    assert inv.get_paged(None, "https://x", "/w") == [{"k": 1}, {"k": 2}]


def test_http_get_sleeps_for_retry_after_then_succeeds(monkeypatch):
    calls, slept = {"n": 0}, []

    def fake_get(url, auth=None, params=None, timeout=None):
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeResponse(status=429, headers={"Retry-After": "7"})
        return FakeResponse(body={"items": []})

    monkeypatch.setitem(sys.modules, "requests", _fake_requests(fake_get))
    monkeypatch.setattr(inv.time, "sleep", slept.append)
    assert inv._http_get("https://x/y", None).json() == {"items": []}
    assert slept == [7.0]                     # the header is actually honoured


def test_http_get_gives_up_after_retries(monkeypatch):
    monkeypatch.setattr(inv.time, "sleep", lambda s: None)
    monkeypatch.setitem(sys.modules, "requests", _fake_requests(
        lambda url, auth=None, params=None, timeout=None:
        FakeResponse(status=503, text="busy")))
    with pytest.raises(RuntimeError, match="HTTP 503"):
        inv._http_get("https://x/y", None)


def _wire_main(monkeypatch, tmp_path, cluster_lists, details=False,
               get_detail=None):
    """Point main() at a fake transport: cluster_lists maps ws key -> items
    or an Exception to raise."""
    monkeypatch.setattr(inv, "AIDP_INSTANCE_OCID", "ocid1.aidataplatform.ok")
    monkeypatch.setattr(inv, "REGION", "r1")
    monkeypatch.setattr(inv, "OUTPUT_XLSX", str(tmp_path / "out.xlsx"))
    monkeypatch.setattr(inv, "FETCH_CLUSTER_DETAILS", details)
    monkeypatch.setattr(inv, "build_signer",
                        lambda profile: (None, "r1", "api_key"))
    # keep the suite runnable without the real oci / requests packages
    monkeypatch.setitem(sys.modules, "oci", types.SimpleNamespace())
    monkeypatch.setitem(sys.modules, "requests", _fake_requests(
        lambda *a, **k: FakeResponse()))
    if get_detail is not None:
        monkeypatch.setattr(inv, "get_detail", get_detail)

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


def _info_map(path):
    from openpyxl import load_workbook

    return [(r[0].value, r[1].value)
            for r in load_workbook(path)["Info"].iter_rows(min_row=2)]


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


def test_main_partial_filter_match_is_warned(monkeypatch, tmp_path):
    _wire_main(monkeypatch, tmp_path, {"ws-a": [user_cluster()]})
    monkeypatch.setattr(inv, "WORKSPACE_FILTER", ["Wws-a", "ghost"])
    assert inv.main() == 0                               # typo doesn't abort
    info = _info_map(tmp_path / "out.xlsx")
    assert ("Warning detail", "WORKSPACE_FILTER: no workspace named 'ghost'") in info


def test_main_detail_fetch_merges_and_reports_outcome(monkeypatch, tmp_path):
    from openpyxl import load_workbook

    _wire_main(monkeypatch, tmp_path, {"ws-a": [user_cluster()]}, details=True,
               get_detail=lambda signer, base, path:
               {"autoTerminationMinutes": 60, "state": None})
    assert inv.main() == 0
    ws = load_workbook(tmp_path / "out.xlsx")["Clusters"]
    assert ws.cell(2, inv.COLUMNS.index("Auto-Term (min)") + 1).value == 60
    assert ("Cluster details fetched", "1 of 1") in _info_map(tmp_path / "out.xlsx")


def test_main_detail_fetch_failure_marks_row_and_info(monkeypatch, tmp_path):
    from openpyxl import load_workbook

    def boom(signer, base, path):
        raise RuntimeError("HTTP 500")

    _wire_main(monkeypatch, tmp_path, {"ws-a": [user_cluster()]}, details=True,
               get_detail=boom)
    assert inv.main() == 0                               # warning, not error
    ws = load_workbook(tmp_path / "out.xlsx")["Clusters"]
    assert ws.cell(2, inv.COLUMNS.index("Auto-Term (min)") + 1).value == "?"
    assert ("Cluster details fetched", "0 of 1") in _info_map(tmp_path / "out.xlsx")


def test_main_save_falls_back_when_output_is_unwritable(monkeypatch, tmp_path):
    saves = []

    class FlakyWorkbook:
        def save(self, path):
            saves.append(str(path))
            if len(saves) == 1:
                raise OSError("locked by Excel")

    _wire_main(monkeypatch, tmp_path, {"ws-a": [user_cluster()]})
    monkeypatch.setattr(inv, "build_workbook",
                        lambda *a, **k: FlakyWorkbook())
    assert inv.main() == 0
    assert len(saves) == 2 and saves[0] != saves[1]      # run not lost


def test_main_reports_missing_dependency(monkeypatch, tmp_path):
    _wire_main(monkeypatch, tmp_path, {"ws-a": []})
    monkeypatch.setitem(sys.modules, "openpyxl", None)   # import -> ImportError
    assert inv.main() == 1
