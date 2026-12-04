#!/usr/bin/env python3
# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v1.0 as shown at
# https://oss.oracle.com/licenses/upl/
"""AIDP cluster inventory — one formatted Excel file with every compute cluster.

Lists every workspace of one Oracle AI Data Platform (AIDP) instance and every
compute cluster in each workspace, then writes a formatted Excel workbook with
each cluster's configuration: driver and worker shapes, OCPUs, memory, GPUs,
autoscaling (min/max workers), Spark version, state, creator, plus derived
columns — Spark task slots (vCPUs), cluster-wide totals at full scale, and an
OPTIONAL list-price cost estimate per hour.

Designed to be sent as a single .py file and run on any workstation:

    pip install oci requests openpyxl
    # edit the CONFIGURATION block below
    python3 aidp_cluster_inventory.py

Authentication reuses the OCI configuration file on the machine (by default
profile [DEFAULT] in ~/.oci/config) — API-key profiles and session-token
profiles (`oci session authenticate`) both work. The OCI user must be able to
use the AIDP instance (the same access used for the Workbench UI). The script
is READ-ONLY: it only calls the two list endpoints below and creates nothing.

    GET /20260430/aiDataPlatforms/{id}/workspaces
    GET /20260430/aiDataPlatforms/{id}/workspaces/{key}/clusters

Output workbook sheets:
    Clusters    one row per cluster, all configuration + derived columns
    Workspaces  per-workspace rollup (cluster counts by state, totals)
    Info        run metadata, any per-workspace errors, and caveats

Exit codes: 0 = complete; 1 = setup/authentication error; 2 = the inventory is
incomplete (at least one workspace's cluster list failed — see the Info sheet).
"""
from __future__ import annotations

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

# Output .xlsx path. Leave "" for aidp_cluster_inventory_<region>_<UTC>.xlsx
# in the current directory.
OUTPUT_XLSX = ""

# Only include workspaces whose display name is in this list (case-insensitive).
# Leave empty to include every workspace.
WORKSPACE_FILTER: list[str] = []

# Add estimated list-price cost columns (USD/hour at min and max scale).
# ESTIMATE ONLY: verify the current rates in the AIDP pricing documentation
# (https://docs.oracle.com/en/cloud/paas/ai-data-platform/aidug/pricing.html)
# and your own contract. GPU clusters are not estimated.
INCLUDE_COST_ESTIMATE = True
RATE_PER_OCPU_HOUR = {"arm": 27, "amd": 67, "intel": 87}  # AIDP Units / OCPU-hour
RATE_PER_MEMORY_GB_HOUR = 3                               # AIDP Units / GB-hour
USD_PER_AIDP_UNIT = 0.001
# ===========================================================================

API_VERSION = "20260430"
RETRIES = 3                 # on HTTP 429 / 5xx, with exponential backoff
BACKOFF_S = 2
TIMEOUT_S = 60

# vCPUs (= Spark task slots) per OCPU, by AIDP compute shape family.
# ARM (Ampere A1): 1 OCPU = 1 core = 1 vCPU. AMD / Intel (SMT): 1 OCPU =
# 1 core = 2 vCPUs. See "OCPUs and vCPUs" in the OCI Compute documentation.
VCPU_PER_OCPU = {"arm": 1, "amd": 2, "intel": 2}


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
    """List-price AIDP Units/hour for one node, or None when not estimable."""
    family = shape_family(shape)
    if family is None or ocpus is None or mem is None or (gpus or 0) > 0:
        return None
    return ocpus * RATE_PER_OCPU_HOUR[family] + mem * RATE_PER_MEMORY_GB_HOUR


def epoch_ms_to_utc(ms) -> str:
    try:
        return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc) \
                       .strftime("%Y-%m-%d %H:%M")
    except (TypeError, ValueError, OSError):
        return ""


def derive_row(workspace: dict, cluster: dict) -> dict:
    """Flatten one cluster API item into the Clusters-sheet row."""
    drv = _cfg(cluster.get("driverConfig"), "driver")
    wrk = _cfg(cluster.get("workerConfig"), "worker")
    runtime = cluster.get("clusterRuntimeConfig") or {}

    family = shape_family(wrk["shape"]) or shape_family(drv["shape"])
    vpo = VCPU_PER_OCPU.get(family) if family else None
    slots_per_worker = (wrk["ocpus"] * vpo
                        if vpo and wrk["ocpus"] is not None else None)

    has_workers = wrk["shape"] is not None and wrk["max"] is not None
    autoscaling = ""
    if has_workers and wrk["min"] is not None:
        autoscaling = "Yes" if wrk["min"] != wrk["max"] else "No"

    def totals(n_workers):
        """(nodes, ocpus, mem, slots, cost_usd) for driver + n workers."""
        if drv["ocpus"] is None:
            return (None,) * 5
        n = (n_workers or 0) if has_workers else 0
        ocpus = drv["ocpus"] + n * (wrk["ocpus"] or 0)
        mem = (drv["mem"] or 0) + n * (wrk["mem"] or 0)
        slots = (ocpus * vpo) if vpo else None
        cost = None
        if INCLUDE_COST_ESTIMATE:
            dc = node_cost_units(drv["shape"], drv["ocpus"], drv["mem"], drv["gpus"])
            wc = (node_cost_units(wrk["shape"], wrk["ocpus"], wrk["mem"], wrk["gpus"])
                  if has_workers else 0)
            if dc is not None and wc is not None:
                cost = round((dc + n * wc) * USD_PER_AIDP_UNIT, 4)
        return (1 + n, ocpus, mem, slots, cost)

    nodes_max, ocpus_max, mem_max, slots_max, cost_max = totals(wrk["max"])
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
        "Spark Slots / Worker": slots_per_worker,
        "Max Nodes (w/ driver)": nodes_max,
        "Max OCPUs": ocpus_max,
        "Max Mem (GB)": mem_max,
        "Max Spark Slots": slots_max,
        "Est. USD/h (min scale)": cost_min,
        "Est. USD/h (max scale)": cost_max,
        "Auto-Term (min)": cluster.get("autoTerminationMinutes"),
        "Created By": cluster.get("createdByName"),
        "Created (UTC)": epoch_ms_to_utc(cluster.get("timeCreated")),
        "Description": cluster.get("description"),
    }


COLUMNS = list(derive_row({}, {}).keys())


def workspace_summary(rows: list[dict]) -> list[dict]:
    """Per-workspace rollup of the cluster rows."""
    by_ws: dict[str, dict] = {}
    for r in rows:
        s = by_ws.setdefault(r["Workspace Key"], {
            "Workspace": r["Workspace"], "Workspace Key": r["Workspace Key"],
            "Clusters": 0, "Active": 0, "Stopped": 0, "Other": 0,
            "Max OCPUs": 0, "Max Mem (GB)": 0, "Est. USD/h (max scale)": 0.0})
        s["Clusters"] += 1
        state = (r["State"] or "").upper()
        key = ("Active" if state == "ACTIVE"
               else "Stopped" if state == "STOPPED" else "Other")
        s[key] += 1
        s["Max OCPUs"] += r["Max OCPUs"] or 0
        s["Max Mem (GB)"] += r["Max Mem (GB)"] or 0
        s["Est. USD/h (max scale)"] = round(
            s["Est. USD/h (max scale)"] + (r["Est. USD/h (max scale)"] or 0), 4)
    return sorted(by_ws.values(), key=lambda s: str(s["Workspace"]).lower())


# ------------------------------------------------------------ Excel output

HEADER_FILL = "305496"      # dark blue
STATE_FILLS = {"ACTIVE": "C6EFCE", "FAILED": "FFC7CE", "DELETING": "FFC7CE"}
MAX_COL_WIDTH = 48
TABLE_STYLE = "TableStyleMedium2"   # blue, banded rows (rendered by Excel)
NUMBER_FORMATS = {"Est. USD/h (min scale)": "0.000",
                  "Est. USD/h (max scale)": "0.000",
                  "Max Mem (GB)": "#,##0", "Max OCPUs": "#,##0",
                  "Max Spark Slots": "#,##0"}


def _write_sheet(ws, headers: list[str], rows: list[list],
                 table_name: str | None = None):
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
        ws.append(row)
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


def build_workbook(rows: list[dict], errors: list[str], meta: dict):
    from openpyxl import Workbook

    wb = Workbook()
    wb.active.title = "Clusters"
    _write_sheet(wb.active, COLUMNS, [[r[c] for c in COLUMNS] for r in rows],
                 table_name="Clusters")

    summary = workspace_summary(rows)
    sum_cols = list(summary[0].keys()) if summary else ["Workspace"]
    _write_sheet(wb.create_sheet("Workspaces"), sum_cols,
                 [[s[c] for c in sum_cols] for s in summary],
                 table_name="Workspaces")

    info = [("Generated (UTC)", meta.get("generated")),
            ("AIDP instance", meta.get("instance")),
            ("Region", meta.get("region")),
            ("OCI profile", meta.get("profile")),
            ("API version", API_VERSION),
            ("Workspaces", meta.get("workspaces")),
            ("Clusters", len(rows)),
            ("Errors", len(errors))]
    info += [("Error detail", e) for e in errors]
    info += [("", ""),
             ("Note", "Read-only inventory; the script creates and changes "
                      "nothing."),
             ("Note", "Cost columns are LIST-PRICE ESTIMATES from the rates "
                      "configured at the top of the script. Verify the rates "
                      "against the AIDP pricing documentation and your "
                      "contract. GPU clusters are not estimated."),
             ("Note", "Spark slots = vCPUs: ARM 1 vCPU/OCPU; AMD and Intel "
                      "2 vCPUs/OCPU (SMT).")]
    _write_sheet(wb.create_sheet("Info"), ["Field", "Value"],
                 [list(pair) for pair in info])
    return wb


# ------------------------------------------------------------ AIDP REST API

def build_signer(profile: str):
    """API-key signer, or a session-token signer when the profile has one."""
    import oci

    config = oci.config.from_file(profile_name=profile)
    region = config.get("region", "")
    if config.get("security_token_file"):
        with open(config["security_token_file"]) as f:
            token = f.read().strip()
        key = oci.signer.load_private_key_from_file(
            config["key_file"], config.get("pass_phrase"))
        return oci.auth.signers.SecurityTokenSigner(token, key), region
    return oci.signer.Signer(
        tenancy=config["tenancy"], user=config["user"],
        fingerprint=config["fingerprint"],
        private_key_file_location=config.get("key_file"),
        pass_phrase=config.get("pass_phrase")), region


def get_paged(signer, base: str, path: str) -> list[dict]:
    """GET {base}{path} following `opc-next-page`, with retry on 429/5xx."""
    import requests

    items, page = [], None
    while True:
        params = {"page": page} if page else None
        for attempt in range(RETRIES + 1):
            resp = requests.get(base + path, auth=signer, params=params,
                                timeout=TIMEOUT_S)
            if resp.status_code == 200:
                break
            if resp.status_code in (429, 500, 502, 503, 504) and attempt < RETRIES:
                time.sleep(BACKOFF_S * 2 ** attempt)
                continue
            raise RuntimeError(f"GET {path} -> HTTP {resp.status_code}: "
                               f"{resp.text[:300]}")
        body = resp.json()
        items += body.get("items", [])
        page = resp.headers.get("opc-next-page")
        if not page:
            return items


def main() -> int:
    if "CHANGE_ME" in AIDP_INSTANCE_OCID:
        print("ERROR: set AIDP_INSTANCE_OCID in the CONFIGURATION block.")
        return 1
    try:
        signer, profile_region = build_signer(OCI_PROFILE)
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
          f"Profile: {OCI_PROFILE}")

    try:
        workspaces = get_paged(signer, base, "/workspaces")
    except Exception as exc:
        print(f"ERROR: could not list workspaces: {exc}\n"
              f"Check AIDP_INSTANCE_OCID, REGION and your access.")
        return 1
    if WORKSPACE_FILTER:
        wanted = {w.lower() for w in WORKSPACE_FILTER}
        workspaces = [w for w in workspaces
                      if str(w.get("displayName", "")).lower() in wanted]
    print(f"Workspaces: {len(workspaces)}")

    rows, errors = [], []
    for ws in workspaces:
        name, key = ws.get("displayName"), ws.get("key")
        try:
            clusters = get_paged(signer, base, f"/workspaces/{key}/clusters")
        except Exception as exc:
            errors.append(f"workspace '{name}' ({key}): {exc}")
            print(f"  {name}: ERROR ({exc})")
            continue
        rows += [derive_row(ws, c) for c in clusters]
        print(f"  {name}: {len(clusters)} cluster(s)")

    rows.sort(key=lambda r: (str(r["Workspace"]).lower(),
                             str(r["Cluster"]).lower()))
    out = OUTPUT_XLSX or (f"aidp_cluster_inventory_{region}_"
                          f"{datetime.now(timezone.utc):%Y%m%d_%H%M}.xlsx")
    meta = {"generated": f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC",
            "instance": AIDP_INSTANCE_OCID, "region": region,
            "profile": OCI_PROFILE, "workspaces": len(workspaces)}
    build_workbook(rows, errors, meta).save(out)
    print(f"\nWrote {len(rows)} cluster(s) from {len(workspaces)} "
          f"workspace(s) -> {out}")
    if errors:
        print(f"INCOMPLETE: {len(errors)} workspace(s) failed "
              f"— see the Info sheet.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
