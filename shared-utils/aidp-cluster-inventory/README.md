# AIDP cluster inventory: every cluster of an instance, in one Excel file

`aidp_cluster_inventory.py` is a single-file, read-only script that lists every
workspace of one Oracle AI Data Platform (AIDP) instance and every compute
cluster in each workspace, and writes a formatted Excel workbook with each
cluster's configuration — plus derived sizing and cost columns. The sheets are
native Excel tables (banded rows, filter buttons, pivot-ready) with a frozen
styled header, state colors, auto-sized columns and numeric formats.

Typical uses: a fleet/capacity review ("what is running, how big, who created
it"), a cost review before right-sizing, or an environment snapshot to attach
to a support or architecture discussion. Because it is one `.py` file that uses
the OCI configuration already on the machine, you can e-mail it to an
administrator and ask for the workbook back.

## What the workbook contains

- **Clusters** — one row per cluster: workspace, name, type, state, Spark
  version, driver shape/OCPUs/memory/GPUs, worker shape/OCPUs/memory/GPUs,
  min/max workers, autoscaling, auto-termination, creator, creation time, and
  derived columns:
  - **Spark Slots / Worker** and **Max Spark Slots** — vCPUs, the unit Spark
    schedules tasks by. ARM shapes provide 1 vCPU per OCPU; AMD and Intel
    shapes provide 2 (SMT). Comparing clusters by OCPU alone is misleading
    across shape families; slots are the comparable unit.
  - **Max Nodes / OCPUs / Mem** — cluster totals at full scale (driver
    included).
  - **Est. USD/h (min / max scale)** — optional list-price estimate from the
    rates in the configuration block. See the caveat below.
- **Workspaces** — per-workspace rollup: cluster counts by state, total OCPUs,
  memory, and estimated cost at full scale.
- **Info** — run metadata, any per-workspace errors, and the caveats.

> [!NOTE]
> **Cost columns are list-price estimates**, computed from the rates at the
> top of the script (AIDP Units per OCPU-hour and per GB-hour). Verify the
> rates against the [AIDP pricing documentation](https://docs.oracle.com/en/cloud/paas/ai-data-platform/aidug/pricing.html)
> and your own contract before using them in any decision. GPU clusters are
> not estimated. The estimate is the cluster's hourly list price while
> running; it says nothing about how many hours it runs.

## Prerequisites

- Python 3.8+ and three packages:

  ```bash
  pip install oci requests openpyxl
  ```

- An OCI configuration file (`~/.oci/config`) with an API-key profile or a
  session-token profile (`oci session authenticate`). The script reuses it
  as-is; no credentials go in the script.
- Your OCI user must be able to use the AIDP instance (the same access you use
  for the Workbench UI). The script only calls the workspace and cluster
  **list** endpoints of the AIDP data plane and creates, changes, and deletes
  nothing.

## Run

Edit the `CONFIGURATION` block at the top of the script:

| Setting | Default | Description |
|---|---|---|
| `AIDP_INSTANCE_OCID` | — (required) | OCID of the AIDP instance. |
| `REGION` | profile's region | Region of the instance, e.g. `us-ashburn-1`. |
| `OCI_PROFILE` | `DEFAULT` | Profile in the OCI configuration file. |
| `OUTPUT_XLSX` | auto-named | Output path for the workbook. |
| `WORKSPACE_FILTER` | all | Only these workspace names (case-insensitive). |
| `INCLUDE_COST_ESTIMATE` | `True` | Add the estimated USD/h columns. |
| `RATE_PER_OCPU_HOUR` etc. | current list rates | Pricing inputs for the estimate. |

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
| `1` | Setup error: configuration, authentication, or workspace listing failed. |
| `2` | Workbook written but incomplete: at least one workspace's cluster list failed (details on the Info sheet). |

## Troubleshooting

- **HTTP 404 on workspaces** — wrong `AIDP_INSTANCE_OCID` or wrong `REGION`
  for that instance.
- **HTTP 401/403** — the profile's user has no access to the instance, or a
  session token expired (`oci session authenticate` again).
- **`No module named 'oci'` / `'requests'` / `'openpyxl'`** — install the
  three prerequisites into the same Python you run the script with.

## Run the tests

The tests are offline: they exercise the derivation and workbook-building
logic with API-shaped fixtures and need neither OCI access nor the OCI SDK.

```bash
pip install pytest openpyxl
python3 -m pytest tests/
```
