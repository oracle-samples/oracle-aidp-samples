#!/usr/bin/env python3
# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v1.0 as shown at
# https://oss.oracle.com/licenses/upl/
"""AIDP cluster inventory — one formatted Excel file with every compute cluster.

Lists every workspace of one Oracle AI Data Platform (AIDP) instance and every
compute cluster in each workspace, then writes a formatted Excel workbook with
each cluster's configuration: driver and worker shapes, OCPUs, memory, GPUs,
autoscaling (min/max workers), Spark version, state, creator, currently active
resources, plus derived columns — Spark task slots (vCPUs), cluster-wide
totals at full scale, and an OPTIONAL list-price cost estimate per hour.

Designed to be sent as a single .py file and run on any workstation:

    pip install oci requests openpyxl
    # edit the CONFIGURATION block below
    python3 aidp_cluster_inventory.py

Authentication reuses the OCI configuration file on the machine (by default
profile [DEFAULT] in ~/.oci/config) — API-key profiles and session-token
profiles (`oci session authenticate`) both work. The OCI user must be able to
use the AIDP instance (the same access used for the Workbench UI). The script
is READ-ONLY: it only calls the GET endpoints below and creates nothing.

    GET /20260430/aiDataPlatforms/{id}/workspaces
    GET /20260430/aiDataPlatforms/{id}/workspaces/{key}/clusters
    GET /20260430/aiDataPlatforms/{id}/workspaces/{key}/clusters/{key}
        (per-cluster detail; optional, see FETCH_CLUSTER_DETAILS)

Output workbook sheets:
    Clusters    one row per cluster, all configuration + derived columns
    Workspaces  per-workspace rollup (every workspace, including empty and
                failed ones, so the sheet always matches the Info counts)
    Info        run metadata, settings used, errors/warnings, and caveats

The workbook contains the instance OCID, workspace and cluster keys, and
creator names — treat it as internal operational data when sharing.

Exit codes: 0 = complete; 1 = setup/authentication error (including a
WORKSPACE_FILTER that matches nothing); 2 = the inventory is incomplete (at
least one workspace's cluster list failed — see the Info sheet).
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timezone

# ============================== CONFIGURATION ==============================
# Everything the script needs. Edit and run — no command-line arguments.

# OCID of the AIDP instance (Console: AI Data Platform -> your instance).
AIDP_INSTANCE_OCID = "ocid1.aidataplatform.oc1..CHANGE_ME"

# Region of the AIDP instance, e.g. "us-ashburn-1", "sa-saopaulo-1".
# Leave "" to use the region of the OCI profile below.
REGION = ""

# Profile in the OCI configuration file (~/.oci/config by default).
OCI_PROFILE = "DEFAULT"

# How to authenticate with that profile:
#   ""               auto: session token when the profile has
#                    security_token_file, API key otherwise
#   "api_key"        force API-key signing (use when your profile inherits a
#                    stale security_token_file from [DEFAULT])
#   "security_token" force session-token signing (oci session authenticate)
AUTH = ""

# Output .xlsx path. Leave "" for aidp_cluster_inventory_<region>_<UTC>.xlsx
# in the current directory. An existing file at this path is overwritten.
OUTPUT_XLSX = ""

# Only include workspaces whose display name is in this list (case-insensitive).
# Leave empty to include every workspace.
WORKSPACE_FILTER: list[str] = []

# Also GET each cluster individually. The cluster LIST response does not carry
# every field (observed live: autoTerminationMinutes is only on the per-cluster
# GET), so this fills those gaps at the cost of one extra read-only call per
# cluster. Set False for very large fleets.
FETCH_CLUSTER_DETAILS = True

# vCPUs (= Spark task slots) per OCPU, by AIDP compute shape family. The
# ratio depends on the underlying processor (see "OCPUs and vCPUs" in the
# OCI Compute shapes documentation). These defaults match what we verified
# live on `arm.generic` (1) and `amd.generic` (2) clusters as of 2026-10;
# confirm on your own clusters (`lscpu`, or Spark's defaultParallelism on a
# running cluster) and adjust here if they differ.
VCPU_PER_OCPU = {"arm": 1, "amd": 2, "intel": 2}

# Add estimated list-price cost columns (USD/hour at min and max scale).
# ESTIMATE ONLY: rates below are the published list rates as of 2026-12
# (https://docs.oracle.com/en/cloud/paas/ai-data-platform/aidug/pricing.html);
# verify them against the current page and your own contract. The rates used
# are recorded on the Info sheet of every workbook. GPU nodes are estimated
# from the per-GPU-hour rate, which includes CPU and memory.
INCLUDE_COST_ESTIMATE = True
RATE_PER_OCPU_HOUR = {"arm": 27, "amd": 67, "intel": 87}  # AIDP Units / OCPU-hour
RATE_PER_MEMORY_GB_HOUR = 3                               # AIDP Units / GB-hour
RATE_PER_GPU_HOUR = 4110                                  # AIDP Units / GPU-hour
USD_PER_AIDP_UNIT = 0.001
# ===========================================================================

API_VERSION = "20260430"
RETRIES = 3                 # on HTTP 429/5xx and connection errors
BACKOFF_S = 2
TIMEOUT_S = 60


# ------------------------------------------------------------ derivations

def shape_family(shape: str | None) -> str | None:
    """'amd.generic' -> 'amd'; None/unknown -> None."""
    if not shape:
        return None
    family = shape.split(".", 1)[0].lower()
    return family if family in VCPU_PER_OCPU else None


def _cfg(node_config: dict | None, shape_key: str) -> dict:
    """Normalize a driverConfig/workerConfig into flat fields (None-safe)."""
    node_config = node_config or {}
    sc = node_config.get(f"{shape_key}ShapeConfig") or {}
    return {"shape": node_config.get(f"{shape_key}Shape"),
            "ocpus": sc.get("ocpus"), "mem": sc.get("memoryInGBs"),
            "gpus": sc.get("gpus"),
            "min": node_config.get("minWorkerCount"),
            "max": node_config.get("maxWorkerCount")}


def node_cost_units(shape: str | None, ocpus, mem, gpus) -> float | None:
    """List-price AIDP Units/hour for one node, or None when not estimable.

    GPU nodes use the per-GPU-hour rate (CPU and memory included, per the
    pricing documentation); CPU nodes need a known shape family, OCPUs and
    memory.
    """
    if (gpus or 0) > 0:
        return gpus * RATE_PER_GPU_HOUR
    family = shape_family(shape)
    if family is None or ocpus is None or mem is None:
        return None
    return ocpus * RATE_PER_OCPU_HOUR[family] + mem * RATE_PER_MEMORY_GB_HOUR


def node_vcpus(shape: str | None, ocpus) -> int | None:
    """vCPUs of one node, or None when the family or size is unknown."""
    family = shape_family(shape)
    if family is None or ocpus is None:
        return None
    return ocpus * VCPU_PER_OCPU[family]


def to_utc(ts) -> str:
    """Epoch milliseconds (observed live) or an ISO date-time string (as the
    REST reference describes) -> 'YYYY-MM-DD HH:MM'; anything else -> ''."""
    if ts in (None, ""):
        return ""
    try:
        return datetime.fromtimestamp(int(ts) / 1000, tz=timezone.utc) \
                       .strftime("%Y-%m-%d %H:%M")
    except (TypeError, ValueError, OSError, OverflowError):
        pass
    try:
        parsed = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M")
    except ValueError:
        return ""


def _replicas(replica_config: dict | None):
    """AI-compute replica count(s), reported as-is (see README note)."""
    if not replica_config:
        return None
    lo = (replica_config.get("minReplicaCount")
          or replica_config.get("replicaCount") or replica_config.get("count"))
    hi = (replica_config.get("maxReplicaCount")
          or replica_config.get("replicaCount") or replica_config.get("count"))
    if lo is None and hi is None:
        return None
    return lo if lo == hi else f"{lo}-{hi}"


def _num(value):
    """8.0 -> 8; other values unchanged."""
    return int(value) if isinstance(value, float) and value.is_integer() else value


def derive_row(workspace: dict, cluster: dict) -> dict:
    """Flatten one cluster API item into the Clusters-sheet row."""
    drv = _cfg(cluster.get("driverConfig"), "driver")
    wrk = _cfg(cluster.get("workerConfig"), "worker")
    runtime = cluster.get("clusterRuntimeConfig") or {}
    active = cluster.get("activeClusterResources") or {}

    has_workers = wrk["shape"] is not None and wrk["max"] is not None
    slots_per_worker = node_vcpus(wrk["shape"], wrk["ocpus"])
    autoscaling = ""
    if has_workers and wrk["min"] is not None:
        autoscaling = "Yes" if wrk["min"] != wrk["max"] else "No"

    def totals(n_workers):
        """(nodes, ocpus, mem, vcpus, cost_usd) for the driver + n workers."""
        if drv["ocpus"] is None:
            return (None,) * 5
        n = (n_workers or 0) if has_workers else 0
        ocpus = drv["ocpus"] + n * (wrk["ocpus"] or 0)
        mem = (drv["mem"] or 0) + n * (wrk["mem"] or 0)
        # vCPUs and cost are summed PER NODE: driver and workers may be
        # different shape families. One unknown component -> unknown total.
        d_vcpus = node_vcpus(drv["shape"], drv["ocpus"])
        vcpus = None
        if d_vcpus is not None and (not n or slots_per_worker is not None):
            vcpus = d_vcpus + n * (slots_per_worker or 0)
        cost = None
        if INCLUDE_COST_ESTIMATE:
            d_cost = node_cost_units(drv["shape"], drv["ocpus"], drv["mem"],
                                     drv["gpus"])
            w_cost = (node_cost_units(wrk["shape"], wrk["ocpus"], wrk["mem"],
                                      wrk["gpus"]) if has_workers else 0)
            if d_cost is not None and w_cost is not None:
                cost = round((d_cost + n * w_cost) * USD_PER_AIDP_UNIT, 4)
        return (1 + n, ocpus, mem, vcpus, cost)

    nodes_max, ocpus_max, mem_max, vcpus_max, cost_max = totals(wrk["max"])
    _, _, _, _, cost_min = totals(wrk["min"])

    return {
        "Workspace": workspace.get("displayName"),
        "Workspace Key": workspace.get("key"),
        "Cluster": cluster.get("displayName"),
        "Cluster Key": cluster.get("key"),
        "Type": cluster.get("type"),
        "State": cluster.get("state"),
        "Spark Version": runtime.get("sparkVersion"),
        "Driver Shape": drv["shape"],
        "Driver OCPUs": drv["ocpus"],
        "Driver Mem (GB)": drv["mem"],
        "Driver GPUs": drv["gpus"],
        "Worker Shape": wrk["shape"],
        "Worker OCPUs": wrk["ocpus"],
        "Worker Mem (GB)": wrk["mem"],
        "Worker GPUs": wrk["gpus"],
        "Min Workers": wrk["min"],
        "Max Workers": wrk["max"],
        "Autoscaling": autoscaling,
        "Replicas": _replicas(cluster.get("replicaConfig")),
        "Spark Slots / Worker": slots_per_worker,
        "Max Nodes (w/ driver)": nodes_max,
        "Max OCPUs": ocpus_max,
        "Max Mem (GB)": mem_max,
        "Max vCPUs (w/ driver)": vcpus_max,
        "Active Executors": _num(active.get("activeExecutorCount")),
        "Active Cores": _num(active.get("activeCores")),
        "Active Mem (GB)": _num(active.get("activeMemoryInGBs")),
        "Est. USD/h (min scale)": cost_min,
        "Est. USD/h (max scale)": cost_max,
        "Auto-Term (min)": cluster.get("autoTerminationMinutes"),
        "Created By": cluster.get("createdByName"),
        "Created (UTC)": to_utc(cluster.get("timeCreated")),
        "Description": cluster.get("description"),
    }


COLUMNS = list(derive_row({}, {}).keys())


def active_columns() -> list[str]:
    """COLUMNS, without the cost columns when the estimate is disabled."""
    if INCLUDE_COST_ESTIMATE:
        return COLUMNS
    return [c for c in COLUMNS if "USD/h" not in c]


def workspace_summary(rows: list[dict], workspaces: list[dict],
                      failed_keys: set | frozenset = frozenset()) -> list[dict]:
    """One rollup row per workspace — including empty and failed ones, so the
    sheet's row count always matches the workspace count on the Info sheet.

    The cost total sums only the clusters that have an estimate; the
    'Clusters w/o Estimate' column says how many are missing from it, and a
    workspace with no estimated cluster shows a blank total, not 0.
    """
    summary = {}
    for ws in workspaces:
        key = ws.get("key")
        summary[key] = {"Workspace": ws.get("displayName"),
                        "Workspace Key": key, "Clusters": 0, "Active": 0,
                        "Stopped": 0, "Other": 0, "Max OCPUs": 0,
                        "Max Mem (GB)": 0}
        if INCLUDE_COST_ESTIMATE:
            summary[key]["Est. USD/h (max scale)"] = None
            summary[key]["Clusters w/o Estimate"] = 0
        summary[key]["Status"] = ("cluster list FAILED"
                                  if key in failed_keys else "")
    for r in rows:
        s = summary.setdefault(r["Workspace Key"], {
            "Workspace": r["Workspace"], "Workspace Key": r["Workspace Key"],
            "Clusters": 0, "Active": 0, "Stopped": 0, "Other": 0,
            "Max OCPUs": 0, "Max Mem (GB)": 0, "Status": ""})
        s["Clusters"] += 1
        state = (r["State"] or "").upper()
        s["Active" if state == "ACTIVE"
          else "Stopped" if state == "STOPPED" else "Other"] += 1
        s["Max OCPUs"] += r["Max OCPUs"] or 0
        s["Max Mem (GB)"] += r["Max Mem (GB)"] or 0
        if INCLUDE_COST_ESTIMATE:
            cost = r.get("Est. USD/h (max scale)")
            if cost is None:
                s["Clusters w/o Estimate"] = (s.get("Clusters w/o Estimate")
                                              or 0) + 1
            else:
                s["Est. USD/h (max scale)"] = round(
                    (s.get("Est. USD/h (max scale)") or 0) + cost, 4)
    return sorted(summary.values(), key=lambda s: str(s["Workspace"]).lower())


# ------------------------------------------------------------ Excel output

HEADER_FILL = "305496"      # dark blue
STATE_FILLS = {"ACTIVE": "C6EFCE", "FAILED": "FFC7CE", "DELETING": "FFC7CE"}
MAX_COL_WIDTH = 48
TABLE_STYLE = "TableStyleMedium2"   # blue, banded rows (rendered by Excel)
NUMBER_FORMATS = {"Est. USD/h (min scale)": "0.000",
                  "Est. USD/h (max scale)": "0.000",
                  "Max Mem (GB)": "#,##0", "Max OCPUs": "#,##0",
                  "Max vCPUs (w/ driver)": "#,##0",
                  "Active Cores": "#,##0", "Active Mem (GB)": "#,##0"}


def _write_sheet(ws, headers: list[str], rows: list[list],
                 table_name: str | None = None):
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    ws.append(headers)
    # Explicit header style so the sheet also looks right in viewers that
    # don't render Excel table styles (Numbers, LibreOffice, Sheets).
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor=HEADER_FILL)
        cell.alignment = Alignment(vertical="center")
    for row in rows:
        ws.append([ILLEGAL_CHARACTERS_RE.sub("", v) if isinstance(v, str)
                   else v for v in row])
        # Values come from the service and may start with "=" (a cluster name
        # or description is attacker-controlled text). openpyxl stores such
        # strings as live formulas; force them back to literal text.
        for cell in ws[ws.max_row]:
            if cell.data_type == "f":
                cell.data_type = "s"
    if "State" in headers:
        col = headers.index("State") + 1
        for r in range(2, ws.max_row + 1):
            fill = STATE_FILLS.get(str(ws.cell(r, col).value or "").upper())
            if fill:
                ws.cell(r, col).fill = PatternFill("solid", fgColor=fill)
    for i, header in enumerate(headers, 1):
        fmt = NUMBER_FORMATS.get(header)
        if fmt:
            for r in range(2, ws.max_row + 1):
                ws.cell(r, i).number_format = fmt
        width = max([len(str(header))] +
                    [len(str(v)) for v in
                     [ws.cell(r, i).value for r in range(2, ws.max_row + 1)]
                     if v is not None] or [0])
        ws.column_dimensions[get_column_letter(i)].width = min(width + 3,
                                                               MAX_COL_WIDTH)
    ws.freeze_panes = "A2"
    if rows and table_name:
        # A native Excel table: banded rows, styled header, filter buttons,
        # and ready to point a pivot table at.
        from openpyxl.worksheet.table import Table, TableStyleInfo

        table = Table(displayName=table_name, ref=ws.dimensions)
        table.tableStyleInfo = TableStyleInfo(name=TABLE_STYLE,
                                              showRowStripes=True)
        ws.add_table(table)
    elif rows:
        ws.auto_filter.ref = ws.dimensions


def build_workbook(rows: list[dict], workspaces: list[dict],
                   failed_keys: set | frozenset, errors: list[str],
                   warnings: list[str], meta: dict):
    from openpyxl import Workbook

    wb = Workbook()
    wb.active.title = "Clusters"
    cols = active_columns()
    _write_sheet(wb.active, cols, [[r[c] for c in cols] for r in rows],
                 table_name="Clusters")

    summary = workspace_summary(rows, workspaces, failed_keys)
    sum_cols = list(summary[0].keys()) if summary else ["Workspace"]
    _write_sheet(wb.create_sheet("Workspaces"), sum_cols,
                 [[s[c] for c in sum_cols] for s in summary],
                 table_name="Workspaces")

    info = [("Generated (UTC)", meta.get("generated")),
            ("AIDP instance", meta.get("instance")),
            ("Region", meta.get("region")),
            ("OCI profile", meta.get("profile")),
            ("Auth mode", meta.get("auth")),
            ("API version", API_VERSION),
            ("Workspace filter", ", ".join(WORKSPACE_FILTER) or "(none)"),
            ("Cluster details fetched", str(FETCH_CLUSTER_DETAILS)),
            ("Workspaces", len(workspaces)),
            ("Clusters", len(rows)),
            ("Errors", len(errors)),
            ("Warnings", len(warnings))]
    info += [("Error detail", e) for e in errors]
    info += [("Warning detail", w) for w in warnings]
    info += [("", ""),
             ("Note", "Read-only inventory; the script creates and changes "
                      "nothing."),
             ("Note", "This workbook contains the instance OCID, workspace "
                      "and cluster keys and creator names — treat it as "
                      "internal operational data when sharing.")]
    if INCLUDE_COST_ESTIMATE:
        info += [
            ("Rates used", f"AIDP Units/h — OCPU: arm {RATE_PER_OCPU_HOUR['arm']}, "
                           f"amd {RATE_PER_OCPU_HOUR['amd']}, "
                           f"intel {RATE_PER_OCPU_HOUR['intel']}; "
                           f"GPU: {RATE_PER_GPU_HOUR}; "
                           f"memory GB: {RATE_PER_MEMORY_GB_HOUR}; "
                           f"1 unit = USD {USD_PER_AIDP_UNIT}"),
            ("Note", "Cost columns are LIST-PRICE ESTIMATES from the rates "
                     "above (script defaults as of 2026-12). Verify them "
                     "against the AIDP pricing documentation and your "
                     "contract. 'Clusters w/o Estimate' on the Workspaces "
                     "sheet counts clusters excluded from the totals.")]
    info += [("Note", "Spark slots = vCPUs. Configured ratios: ARM 1 "
                      "vCPU/OCPU; AMD and Intel 2 vCPUs/OCPU (SMT) — see "
                      "VCPU_PER_OCPU in the script and confirm on your own "
                      "clusters.")]
    _write_sheet(wb.create_sheet("Info"), ["Field", "Value"],
                 [list(pair) for pair in info])
    return wb


# ------------------------------------------------------------ AIDP REST API

def build_signer(profile: str):
    """(signer, profile_region, auth_mode) honouring the AUTH setting."""
    import oci

    config = oci.config.from_file(profile_name=profile)
    region = config.get("region", "")
    mode = (AUTH or "").strip().lower()
    if not mode:
        mode = ("security_token" if config.get("security_token_file")
                else "api_key")
    if mode == "security_token":
        token_path = os.path.expanduser(config["security_token_file"])
        with open(token_path) as f:
            token = f.read().strip()
        key = oci.signer.load_private_key_from_file(
            os.path.expanduser(config["key_file"]), config.get("pass_phrase"))
        return oci.auth.signers.SecurityTokenSigner(token, key), region, mode
    if mode == "api_key":
        return oci.signer.Signer(
            tenancy=config["tenancy"], user=config["user"],
            fingerprint=config["fingerprint"],
            private_key_file_location=os.path.expanduser(config["key_file"]),
            pass_phrase=config.get("pass_phrase")), region, mode
    raise ValueError(f"AUTH={AUTH!r}: use '', 'api_key' or 'security_token'")


def _http_get(url: str, signer, params: dict | None = None):
    """One GET with retries on 429/5xx (honouring Retry-After), timeouts and
    connection errors. Returns the response; raises RuntimeError otherwise."""
    import requests

    for attempt in range(RETRIES + 1):
        try:
            resp = requests.get(url, auth=signer, params=params,
                                timeout=TIMEOUT_S)
        except requests.RequestException as exc:
            if attempt < RETRIES:
                time.sleep(BACKOFF_S * 2 ** attempt)
                continue
            raise RuntimeError(f"GET {url} failed: {exc}") from exc
        if resp.status_code == 200:
            return resp
        if resp.status_code in (429, 500, 502, 503, 504) and attempt < RETRIES:
            try:
                delay = float(resp.headers.get("Retry-After", ""))
            except ValueError:
                delay = BACKOFF_S * 2 ** attempt
            time.sleep(delay)
            continue
        raise RuntimeError(f"GET {url} -> HTTP {resp.status_code}: "
                           f"{resp.text[:300]}")


def get_paged(signer, base: str, path: str) -> list[dict]:
    """GET {base}{path} following `opc-next-page` pagination."""
    items, page = [], None
    while True:
        resp = _http_get(base + path, signer,
                         params={"page": page} if page else None)
        items += resp.json().get("items", [])
        page = resp.headers.get("opc-next-page")
        if not page:
            return items


def get_detail(signer, base: str, path: str) -> dict:
    """GET {base}{path}: one object."""
    return _http_get(base + path, signer).json()


def main() -> int:
    if "CHANGE_ME" in AIDP_INSTANCE_OCID:
        print("ERROR: set AIDP_INSTANCE_OCID in the CONFIGURATION block.")
        return 1
    # Fail fast on missing dependencies — not after minutes of API calls.
    try:
        import openpyxl  # noqa: F401
        import requests  # noqa: F401
    except ImportError as exc:
        print(f"ERROR: missing dependency ({exc.name}). "
              f"Run: pip install oci requests openpyxl")
        return 1
    try:
        signer, profile_region, auth_mode = build_signer(OCI_PROFILE)
    except Exception as exc:
        print(f"ERROR: could not load OCI profile [{OCI_PROFILE}]: {exc}")
        return 1
    region = REGION or profile_region
    if not region:
        print("ERROR: no region: set REGION or add one to the OCI profile.")
        return 1
    base = (f"https://aidp.{region}.oci.oraclecloud.com/{API_VERSION}"
            f"/aiDataPlatforms/{AIDP_INSTANCE_OCID}")
    print(f"Instance: {AIDP_INSTANCE_OCID}\nRegion  : {region}   "
          f"Profile: {OCI_PROFILE} ({auth_mode})")

    try:
        all_workspaces = get_paged(signer, base, "/workspaces")
    except Exception as exc:
        print(f"ERROR: could not list workspaces: {exc}\n"
              f"Check AIDP_INSTANCE_OCID, REGION and your access.")
        return 1
    workspaces = all_workspaces
    if WORKSPACE_FILTER:
        wanted = {w.lower() for w in WORKSPACE_FILTER}
        workspaces = [w for w in all_workspaces
                      if str(w.get("displayName", "")).lower() in wanted]
        if not workspaces:
            names = ", ".join(sorted(str(w.get("displayName"))
                                     for w in all_workspaces)) or "(none)"
            print(f"ERROR: WORKSPACE_FILTER matched no workspace. "
                  f"Available: {names}")
            return 1
    print(f"Workspaces: {len(workspaces)}")

    rows, errors, warnings, failed_keys = [], [], [], set()
    for ws in workspaces:
        name, key = ws.get("displayName"), ws.get("key")
        try:
            clusters = get_paged(signer, base, f"/workspaces/{key}/clusters")
        except Exception as exc:
            errors.append(f"workspace '{name}' ({key}): {exc}")
            failed_keys.add(key)
            print(f"  {name}: ERROR ({exc})")
            continue
        if FETCH_CLUSTER_DETAILS:
            enriched = []
            for c in clusters:
                try:
                    detail = get_detail(signer, base,
                                        f"/workspaces/{key}/clusters/"
                                        f"{c.get('key')}")
                    c = {**c, **{k: v for k, v in detail.items()
                                 if v is not None}}
                except Exception as exc:
                    warnings.append(f"cluster '{c.get('displayName')}' in "
                                    f"'{name}': detail fetch failed ({exc}); "
                                    f"list data used")
                enriched.append(c)
            clusters = enriched
        rows += [derive_row(ws, c) for c in clusters]
        print(f"  {name}: {len(clusters)} cluster(s)")

    rows.sort(key=lambda r: (str(r["Workspace"]).lower(),
                             str(r["Cluster"]).lower()))
    out = OUTPUT_XLSX or (f"aidp_cluster_inventory_{region}_"
                          f"{datetime.now(timezone.utc):%Y%m%d_%H%M}.xlsx")
    meta = {"generated": f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC",
            "instance": AIDP_INSTANCE_OCID, "region": region,
            "profile": OCI_PROFILE, "auth": auth_mode}
    wb = build_workbook(rows, workspaces, failed_keys, errors, warnings, meta)
    try:
        wb.save(out)
    except OSError as exc:
        # e.g. the target file is open in Excel — don't lose the run.
        fallback = (f"aidp_cluster_inventory_"
                    f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.xlsx")
        print(f"WARNING: could not write {out} ({exc}); "
              f"writing {fallback} instead.")
        wb.save(fallback)
        out = fallback
    print(f"\nWrote {len(rows)} cluster(s) from {len(workspaces)} "
          f"workspace(s) -> {out}")
    if warnings:
        print(f"{len(warnings)} warning(s) — see the Info sheet.")
    if errors:
        print(f"INCOMPLETE: {len(errors)} workspace(s) failed "
              f"— see the Info sheet.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
