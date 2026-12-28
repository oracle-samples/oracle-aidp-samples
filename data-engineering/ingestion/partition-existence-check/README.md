# Partition Existence Check

Answer *"has the partition landed?"* in well under a second — one Hadoop FileSystem call on the
table's Object Storage location instead of a Spark query — and use it to skip a scheduled run
before any heavy work starts.

```python
def partition_exists(table, column, value):
    """True if the Hive-style folder <column>=<value> exists under the table's location."""
    Path = spark._jvm.org.apache.hadoop.fs.Path
    conf = spark._jsc.hadoopConfiguration()
    rows = spark.sql(f"DESCRIBE FORMATTED {table}").collect()
    location = next(r.data_type for r in rows if r.col_name.strip() == "Location")
    p = Path(f"{location}/{column}={value}")
    return p.getFileSystem(conf).exists(p)

if not partition_exists("bronze.events", "event_date", "2026-12-22"):
    print("partition not landed yet — skipping this run")
    # stop the notebook / task here
```

## Why this works

`oci://` locations on AIDP answer the Hadoop FileSystem API with the cluster's own identity — no
keys in the notebook. `exists()` is a single Object Storage metadata call that runs on the driver:
no Spark job, no executors involved, no scan. The location lookup via `DESCRIBE FORMATTED` works on
any table format — managed Delta tables as well as the external Avro/Parquet/CSV tables where
missing-partition queries are most expensive.

Measured on a live AIDP workspace:

| Check | Latency |
|---|---|
| `fs.exists()` — hit or miss, 3-partition demo table | ~0.1 s |
| `fs.exists()` — same call against a ~1 TB, ~1,000-file table | ~0.1 s (constant) |
| The helper as written (location lookup via `DESCRIBE FORMATTED` + `exists`) | ~0.4–0.6 s |
| Cheapest SQL probe (`SELECT 1 … LIMIT 1`, log-pruned) | ~0.5–1 s |
| The empty job run the gate avoids | minutes |

## What the notebook covers

[`partition_existence_check.ipynb`](partition_existence_check.ipynb):

1. the `partition_exists()` helper and a timed hit/miss demo on a small partitioned Delta table;
2. the **gate pattern** — skip the run at the top of the job when the partition is absent;
3. a `path_exists()` variant for **landing zones**, where files arrive before any table exists and
   the filesystem is the only truth;
4. the **Delta caveats**: a partition folder can exist holding only tombstoned files awaiting
   `VACUUM` (the transaction log is the truth — the notebook shows the cheap log-backed double
   check), and `SHOW PARTITIONS` is not supported on Delta tables, which is why this route is
   needed at all.

## How to run

1. Import `partition_existence_check.ipynb` into your AIDP workspace.
2. Attach any Spark cluster and run all cells — the notebook creates a small demo schema
   (`partition_check_demo`) and drops it in the last cell. Nothing else is touched.

## When *not* to use it

If your concern is query cost rather than job startup, you don't need this: a filter on the
partition column already lets Spark prune to the matching partition. The gate saves the run that
would have found nothing, not the scan inside a run that has data.
