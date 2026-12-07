# AIDP cluster inventory: every cluster of an instance, in one Excel file

`aidp_cluster_inventory.py` is a single-file, read-only script that lists every
workspace of one Oracle AI Data Platform (AIDP) instance and every compute
cluster in each workspace, and writes a formatted Excel workbook with each
cluster's configuration — plus derived sizing and cost columns. The Clusters
and Workspaces sheets are native Excel tables (banded rows, filter buttons, pivot-ready) with a frozen
styled header, state colors, auto-sized columns and numeric formats.

Typical uses: a fleet/capacity review ("what is running, how big, who created
it"), a cost review before right-sizing, or an environment snapshot to attach
to a support or architecture discussion. Because it is one `.py` file that uses
the OCI configuration already on the machine, you can e-mail it to an
administrator and ask for the workbook back.

> [!NOTE]
> The workbook itself contains the instance OCID, workspace and cluster keys,
> and creator names — treat it as internal operational data when you share it.
> If you set `OUTPUT_XLSX`, an existing file at that path is overwritten (an
> unwritable path, e.g. the file open in Excel, falls back to a new name
> instead of losing the run).

## What the workbook contains

- **Clusters** — one row per cluster: workspace, name, type, state, Spark
  version, driver shape/OCPUs/memory/GPUs, worker shape/OCPUs/memory/GPUs,
  min/max workers, autoscaling, auto-termination, creator, creation time,
  currently active resources (executors, cores, memory), and derived columns:
  - **Spark Slots / Worker** and **Max vCPUs (w/ driver)** — vCPUs, the unit
    Spark schedules tasks by, computed **per node** (driver and workers may be
    different shape families). On the clusters we verified, ARM shapes provided
    1 vCPU per OCPU and AMD/Intel shapes 2 (SMT) — the ratio depends on the
    underlying processor, so see `VCPU_PER_OCPU` in the script and confirm on
    your own clusters. Comparing clusters by OCPU alone is misleading across
    shape families; vCPUs are the comparable unit.
  - **Max Nodes / OCPUs / Mem** — cluster totals at full scale (driver
    included).
  - **Est. USD/h (min / max scale)** — optional list-price estimate from the
    rates in the configuration block. See the caveat below.
  - **Replicas** — AI-compute replica bounds (`minReplica`/`maxReplica`;
    unspecified means one replica). Sizing totals (nodes, OCPUs, memory,
    vCPUs) are multiplied per replica, as the REST reference documents; the
    **cost estimate stays blank for multi-replica clusters**, because replica
    pricing is not publicly documented (they are counted under "Clusters w/o
    Estimate").
  - Totals are never partial: when a component is unknown (an unrecognized
    shape, missing sizing), the row's total is blank rather than a
    driver-only number under a "Max" heading, and the workspace rollup
    counts it in **Clusters w/ Unknown Size**.
  - When a per-cluster detail fetch fails, detail-only cells (Auto-Term)
    show `?` and the Info sheet reports how many detail reads succeeded.
- **Workspaces** — per-workspace rollup: cluster counts by state, total OCPUs,
  memory, and estimated cost at full scale. Every workspace appears — empty
  ones with zero counts, failed ones flagged in a Status column with blank
  numbers — so the row count always matches the Info sheet. **Clusters w/o
  Estimate** and **Clusters w/ Unknown Size** count the clusters excluded
  from the cost and size totals (a workspace with nothing to sum shows a
  blank total, never a misleading 0).
- **Info** — run metadata, the settings and pricing rates used (so a workbook
  can be audited later), any errors/warnings, and the caveats.

> [!NOTE]
> **Cost columns are list-price estimates**, computed from the rates at the
> top of the script (AIDP Units per OCPU-hour and per GB-hour; GPU nodes use
> the per-GPU-hour rate, which includes CPU and memory). The defaults are the
> published rates as of 2026-12; verify them against the
> [AIDP pricing documentation](https://docs.oracle.com/en/cloud/paas/ai-data-platform/aidug/pricing.html)
> and your own contract before using them in any decision. The rates used are
> written to the Info sheet. The estimate is the cluster's hourly list price
> while running; it says nothing about how many hours it runs. Clusters with
> more than one AI Compute replica are sized but not priced (replica pricing
> is not publicly documented).

## Prerequisites

- Python 3.8+ and three packages:

  ```bash
  pip install oci requests openpyxl
  ```

- An OCI configuration file (`~/.oci/config`) with an API-key profile or a
  session-token profile (`oci session authenticate`). The script reuses it
  as-is; no credentials go in the script.
- Your OCI user must be able to use the AIDP instance (the same access you use
  for the Workbench UI). The script only calls GET endpoints of the
  [AIDP data-plane REST API](https://docs.oracle.com/en/cloud/paas/ai-data-platform/aiwap/)
  (workspace list, cluster list, optional per-cluster read) and creates,
  changes, and deletes nothing.

## Run

Edit the `CONFIGURATION` block at the top of the script:

| Setting | Default | Description |
|---|---|---|
| `AIDP_INSTANCE_OCID` | — (required) | OCID of the AIDP instance. |
| `REGION` | profile's region | Region of the instance, e.g. `us-ashburn-1`. |
| `OCI_PROFILE` | `DEFAULT` | Profile in the OCI configuration file. |
| `AUTH` | auto | `api_key` or `security_token`; set explicitly when your profile inherits a stale `security_token_file` from `[DEFAULT]`. |
| `OUTPUT_XLSX` | auto-named | Output path for the workbook (overwritten if present). |
| `WORKSPACE_FILTER` | all | Only these workspace names (case-insensitive). Matching none is an error, not an empty workbook; names that match nothing are warned about and listed on the Info sheet. |
| `FETCH_CLUSTER_DETAILS` | `True` | Also GET each cluster: the list response omits some fields (observed live: `autoTerminationMinutes`). One extra read-only call per cluster; set `False` for very large fleets. A failed detail read marks the row's detail-only cells with `?`; the Info sheet shows how many detail reads succeeded. |
| `VCPU_PER_OCPU` | ARM=1, AMD/Intel=2 | vCPUs per OCPU per shape family; the defaults match the clusters we verified live as of 2026-10. Confirm on your own clusters (`lscpu` on a running cluster) and adjust if they differ. |
| `INCLUDE_COST_ESTIMATE` | `True` | Add the estimated USD/h columns (off: the columns and their notes disappear). |
| `RATE_PER_OCPU_HOUR` etc. | list rates, 2026-12 | Pricing inputs for the estimate; recorded on the Info sheet. |

Then:

```bash
python3 aidp_cluster_inventory.py
```

Console output shows progress per workspace; the workbook path is printed at
the end.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Complete inventory written. |
| `1` | Setup error: configuration, authentication, missing dependency, workspace listing failed, or `WORKSPACE_FILTER` matched nothing. |
| `2` | Workbook written but incomplete: at least one workspace's cluster list failed (details on the Info sheet). |

A failed per-cluster detail fetch is a warning on the Info sheet (list data is
used for that cluster), not an exit-code-2 error.

## Troubleshooting

- **HTTP 404 on workspaces** — wrong `AIDP_INSTANCE_OCID` or wrong `REGION`
  for that instance.
- **HTTP 401/403** — the profile's user has no access to the instance, or a
  session token expired (`oci session authenticate` again). If a named
  API-key profile still gets 401, it may be inheriting a stale
  `security_token_file` from `[DEFAULT]`: set `AUTH = "api_key"`.
- **`No module named 'oci'` / `'requests'` / `'openpyxl'`** — install the
  three prerequisites into the same Python you run the script with (the
  script checks before calling the API).

## Run the tests

The tests are offline — they need only `pytest` and `openpyxl` (not the OCI
SDK): derivations and workbook building run against API-shaped fixtures, and
the HTTP layer (pagination, retry/`Retry-After`, exit codes) runs against a
fake transport. The cost assertions pin their own rates, so editing the rates
at the top of the script does not break the suite.

```bash
pip install pytest openpyxl
python3 -m pytest tests/
```
