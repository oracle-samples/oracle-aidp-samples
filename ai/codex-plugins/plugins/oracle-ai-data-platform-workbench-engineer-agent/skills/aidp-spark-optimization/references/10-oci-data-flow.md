# OCI Data Flow: running and tuning Spark batch applications

Routes here when: the workload is an **OCI Data Flow application** (`ocid1.dataflowapplication…`), not an AIDP cluster, and you need to know where a setting goes, which log to read, or how to measure a run. **Core idea:** the Spark techniques in this skill apply unchanged; what differs from AIDP is **where settings go, how long they live, and where the evidence is.**

Items marked *(observed)* were seen on Spark 3.5.0 Data Flow runs and aren't documented behaviour. Check them on your own run.

## What changes compared with AIDP

| Topic | AIDP cluster | Data Flow application |
|---|---|---|
| SparkSession | One per cluster, shared; `spark.conf.set` leaks to other notebooks | One per run. Settings end with the run; nothing to revert. Threads of the same application still share the session |
| `[notebook]` keys (`spark.sql.*`) | `spark.conf.set` | Application or run configuration, or `spark.conf.set` in the code |
| `[cluster-create]` keys (`spark.memory.*`, `spark.io.compression.*`, `spark.serializer`, `spark.executor.extraJavaOptions`) | Cluster config + restart | **Application or run configuration**; they apply from the next run. `spark.conf.set` in the code is too late |
| Task slots per executor | 2 × OCPU | 2 × OCPU on the x86 flex shapes *(observed: 16 OCPU = 32 slots)* |
| Start-up | Cluster already runs | Each run starts its own executors; allow a few minutes |
| Spark UI | Live only, unless you snapshot it | Per run, from the run's page in the Console |

```bash
# one run with a changed setting, the application itself untouched: the safe way to A/B
oci data-flow run create --application-id "$APP" --compartment-id "$COMPARTMENT" --display-name "ab-broadcast-64m" \
  --configuration '{"spark.sql.autoBroadcastJoinThreshold":"64m"}'
```
- Don't assume that the run's configuration is merged with the application's: pass every key the run needs, and check the created run (`oci data-flow run get`) and the Environment tab before you trust the result.
- Some keys are reserved and refused with a 400 error. Never change `spark.master`: the run would not use the resources you provisioned.
- Before adding a key that holds a list or a string of options (`spark.executor.extraJavaOptions`, `spark.sql.extensions`, `spark.sql.optimizer.excludedRules`), look for an existing value and **append** to it.

Useful Data Flow keys ([supported properties](https://docs.oracle.com/iaas/data-flow/using/dfs_provide_jvm_options.htm)): `spark.dataflow.acquireQuotaTimeout` (wait for capacity instead of failing), `spark.dataflow.overAllocationRatio` (> 1.0 tolerates a few executors that fail to start), `spark.scheduler.minRegisteredResourcesRatio` (start before every executor has registered), `dataflow.auth=resource_principal` (needed for runs over 24 hours).

## Which log holds what

| Look for | In |
|---|---|
| Your own prints, Python tracebacks | `spark_application_stdout`, `spark_application_stderr` |
| Stage scheduling, executor registration and loss, exit codes | `spark_driver_stderr` |
| Task-level errors, storage retries | `spark_executor_stderr` |
| **JVM warnings (code cache, GC)** | **`spark_executor_stdout`**. Searching only stderr misses the detail *(observed)* |

```bash
oci data-flow run list-logs --run-id "$RUN" --query 'data[].name'
oci data-flow run get-log --run-id "$RUN" --name spark_executor_stdout_<timestamp>.log.gz --file ex.gz
(gzip -dc ex.gz 2>/dev/null || cat ex.gz) | grep -a "Compiler has been disabled"   # some .gz files are plain text (observed)
```
Driver and executor logs are uploaded in intervals, so wait for the run to end before concluding that a message isn't there.

## Symptoms that are specific to dedicated, short-lived clusters

| Symptom | Likely cause | What to do |
|---|---|---|
| Executor lost with **exit code 137** | The container's memory limit, not the heap: heap + overhead (off-heap, network and compression buffers, metaspace, code cache) went over | Raise `spark.executor.memoryOverhead` or `spark.executor.memoryOverheadFactor`. A bigger heap inside the same container makes it worse |
| Pods exit within minutes, before registering, until the run fails | One executor can't start. If the others work with the same settings, suspect the machine or its network before the settings | Repeat the run once unchanged; `spark.dataflow.overAllocationRatio` |
| Slow tasks in **many different stages, always on the same executor** | That executor: a full code cache (`05-codegen.md`), stalled storage reads, a slow host. It isn't skew | Group the slowest tasks by executor before you tune the query (`diagnosis.md`) |

## Keep the event log, so that runs can be compared later

The event log has every task's metrics and makes A/B comparisons possible weeks later. `spark.eventLog.dir` is reserved by Data Flow; the driver writes the log under `/logs/spark` *(observed, may change)*. The file is complete only after Spark has stopped:

```python
# entry.py: runs the real script, then copies the finished event log to your own bucket
import gzip, os, runpy, shutil
from pathlib import Path
import oci

NAMESPACE, BUCKET = "<namespace>", "<bucket>"

def save_event_log():
    from pyspark import SparkContext
    if SparkContext._active_spark_context:
        SparkContext._active_spark_context.stop()                 # completes the file
    signer = oci.auth.signers.get_resource_principals_signer()    # needs dataflow.auth=resource_principal and a policy
    upload = oci.object_storage.UploadManager(oci.object_storage.ObjectStorageClient({}, signer=signer))
    for f in Path("/logs/spark").iterdir():
        if f.is_file() and not f.is_symlink() and not f.name.endswith(".inprogress"):
            with open(f, "rb") as src, gzip.open(f"/tmp/{f.name}.gz", "wb", compresslevel=1) as out:
                shutil.copyfileobj(src, out)
            upload.upload_file(NAMESPACE, BUCKET, f"eventlog/{os.environ['DATAFLOW_RUN_ID']}/{f.name}.gz", f"/tmp/{f.name}.gz")

try:
    runpy.run_path("main.py", run_name="__main__")                # main.py comes along through spark.files
finally:
    try:
        save_event_log()
    except Exception as e:                                        # never let bookkeeping hide the job's own result
        print("event log not saved:", e)
```
The event log contains the Spark configuration. **If a password or a token is passed as a Spark property, it ends up in the log**, so treat the bucket accordingly, or read secrets from OCI Vault in the code instead.

## Measuring a change on Data Flow

1. Change one thing per run, through the run's configuration.
2. Give every time window its own baseline: same shape, same region, same input. Two identical long runs commonly differ by 3 to 4%.
3. Start from the same data. A pipeline that MERGEs into its own tables is faster or slower the second time. Restore the tables (`RESTORE TABLE … TO VERSION AS OF`, shallow clones) before each run.
4. Compare the **whole run**, not only the phase you changed (`diagnosis.md`, *Reading rules*).
5. Compare results as well as times, with the control described there for queries whose ties aren't ordered.
