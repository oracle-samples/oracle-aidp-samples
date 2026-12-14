# df2aidp implementation and usage guide

`df2aidp` moves a Python batch job from OCI Data Flow to an existing AIDP cluster. Data Flow distributes the dependency archive for a run, while AIDP can make Python packages available to the whole cluster or to one notebook session. The CLI inspects the archive and the target runtime, records your choice of scope, and keeps the script and its argument order together during deployment. [Data Flow dependency archives](https://docs.oracle.com/en-us/iaas/Content/data-flow/using/third-party-provide-archive.htm)

## Choose where libraries belong

```mermaid
flowchart TD
    inputs["Data Flow run, script and archive.zip"] --> plan["Plan against the target runtime and chosen scope"]
    plan -->|Ready for cluster scope| cluster["Apply wheels to the cluster and create a Python task"]
    plan -->|Ready for notebook scope| notebook["Stage wheels and create a Notebook task"]
    plan -->|Build or review needed| revise["Resolve the finding and plan again"]
    cluster --> verify["Check imports and replay the script to a fresh sink"]
    notebook --> verify
    verify --> compare["Compare schemas and rows"]
    reference["Data Flow reference output"] --> compare
```

| Choice in `plan` | When to use it | How AIDP runs the script |
| --- | --- | --- |
| `--library-scope cluster` (default) | Jobs on the cluster can share the same package versions. | `apply` registers the required wheels on the cluster and creates a Python script task. |
| `--library-scope notebook` | The job needs its own Python versions on shared compute. | `apply` stages the wheels and generates a Notebook task. At execution the notebook installs its dependencies and runs the original script with its recorded arguments. |

Choose the scope for the whole job. Within that scope, the planner decides how to supply each distribution. For a compiled Python extension, provide the wheel tags supported by both the driver and executors. If the Python code calls a JVM library, the corresponding JAR must also be available on the cluster and declared in the target profile. [Cluster libraries](https://docs.oracle.com/en/cloud/paas/ai-data-platform/aidug/manage-libraries.html) · [Notebook-scoped libraries](https://docs.oracle.com/en/cloud/paas/ai-data-platform/aidug/notebook-scoped-libraries.html)

## Collect the inputs

Start from a successful Data Flow run with a retained output you can read. Save its JSON export and the exact script and ZIP it submitted. These commands run from `getting-started/migration/dataflow_to_aidp`. Set `DF_PROFILE`, `DF_REGION` and `DF_RUN_ID` for the source run and `AIDP_PROFILE` and `AIDP_REGION` for the destination. If your OCI CLI profile uses a session token, run `export OCI_CLI_AUTH=security_token` before the reads.

```bash
python -m pip install '.[apply]'
mkdir -p work
oci data-flow run get --run-id "$DF_RUN_ID" --profile "$DF_PROFILE" \
  --region "$DF_REGION" --output json > work/run.json
```

Read `data.file-uri` and `data.archive-uri` in the export to locate the submitted files. For a URI of the form `oci://bucket@namespace/path/to/object`, the object name is the full path after the first slash, with any URL escapes decoded. Set the bucket, namespace and object name for each file below, and set each region to the region of that bucket. For a run with architecture-specific archives, select the ZIP used by the reference run that matches the target architecture.

```bash
SCRIPT="work/$(basename "$SCRIPT_OBJECT")"
ARCHIVE=work/archive.zip
oci os object get --namespace-name "$SCRIPT_NAMESPACE" --bucket-name "$SCRIPT_BUCKET" \
  --name "$SCRIPT_OBJECT" --file "$SCRIPT" --profile "$DF_PROFILE" --region "$SCRIPT_REGION"
oci os object get --namespace-name "$ARCHIVE_NAMESPACE" --bucket-name "$ARCHIVE_BUCKET" \
  --name "$ARCHIVE_OBJECT" --file "$ARCHIVE" --profile "$DF_PROFILE" --region "$ARCHIVE_REGION"
```

Use the script and archive bytes from the reference run for both `plan` and `apply`. If the objects have changed since that run, use the retained copies or specify their original Object Storage version IDs when downloading them.

Describe the target in `work/target.yaml`. Replace the placeholders below with existing resource identifiers and a writable workspace folder. Set the Python and Spark versions to the values on your cluster. If a dependency is already present at the same version on all nodes, list it under `provided_packages`. Add `supported_tags` from the target when the archive contains native wheels.

```yaml
python_version: "3.11.0"
provided_packages: {}
deployment:
  instance_id: YOUR_AIDP_INSTANCE_OCID
  workspace_key: YOUR_WORKSPACE_KEY
  cluster_key: YOUR_CLUSTER_KEY
  workspace_folder: /Workspace/Shared
  spark_version: "3.5.0"
```

## Plan the migration

Set `LIBRARY_SCOPE` to `cluster` or `notebook`. The following command reads local inputs, checks package metadata and writes a plan that pins the archive and script by SHA-256. Use an application export with `--application` to assess application defaults, or a run export with `--run` to assess the effective submission.

```bash
df2aidp plan --run work/run.json --script "$SCRIPT" --archive "$ARCHIVE" \
  --target work/target.yaml --library-scope "$LIBRARY_SCOPE" --out work/migration
```

| Reported decision | What to do next |
| --- | --- |
| Reuse | Check the reported provider. It can be an existing target package or an intact compatible wheel from the ZIP. |
| Reconstruct | `apply` can rebuild the wheel from the recorded pure-Python files and package data. |
| Needs a compatible build | Supply a wheel for the target Python ABI and platform, then generate a new plan. |
| Needs review | Resolve the reported conflict, missing dependency or runtime information and plan again. |

Use a plan with status `ready` for deployment. It establishes that the dependencies passed the archive checks. Executing the workload against a reference checks how they behave together.

## Apply the plan

The AIDP profile needs access to the target cluster, workspace files and jobs. Cluster-scope wheel registration also needs permission to manage cluster libraries. `apply` validates the source against the plan, prepares the wheels and creates an unscheduled job. In notebook mode, the generated launcher verifies the staged script, sets its arguments and executes it as `__main__`.

```bash
df2aidp apply work/migration/plan.json --source work/run.json \
  --archive "$ARCHIVE" --script "$SCRIPT" --profile "$AIDP_PROFILE" \
  --region "$AIDP_REGION" --format json > work/migration/apply.json
```

The receipt identifies the job, original script and installed or staged wheels. Keep the plan directory and its `.df2aidp` journal for verification and retries. A cluster-scoped installation that requires a restart reports that condition. Use `--allow-restart` when you intend to restart that shared cluster.

## Verify with fresh test outputs

Describe every output the original script writes in `work/parity.yaml`. The example below fits a script called with `--input INPUT_URI --output OUTPUT_URI`. Its output URI is argument 3, counting from zero after the script name. Set `reference` to the exact URI in the successful Data Flow run and `test_root` to a separate, writable prefix. Set the import names to the actual modules your workload loads.

```yaml
test_root: oci://your-test-bucket@your_namespace/replays/orders
outputs:
  - name: orders
    format: parquet
    argument_index: 3
    reference: oci://your-reference-bucket@your_namespace/orders
imports:
  sample-pricing: [sample_pricing]
  sample-units: [sample_units]
```

`verify` rewrites the bound output argument for the replay. Give the AIDP job identity read access to the input and reference and write access to the test destination. If it reads a verified copy of the reference, add its URI as `snapshot` on the output. A moved input can be bound under `inputs` with its own `argument_index`, original `reference`, and readable `snapshot`. Parameterize any hard-coded writes in the original workload before running a replay.

Choose a new attempt label for a fresh comparison. Reuse the label with the same plan, reference and case to resume an attempt.

```bash
ATTEMPT=orders-01
df2aidp verify work/migration/plan.json --reference-run work/run.json \
  --case work/parity.yaml --attempt "$ATTEMPT" --profile "$AIDP_PROFILE" \
  --region "$AIDP_REGION" --format json > "work/migration/verify-$ATTEMPT.json"
```

A passing report records the import checks on the driver and executors and the comparison of schemas and rows, including duplicates. Read `outputs[].test` to locate each new sink.

For a timestamp-sensitive job, print the effective time zone from the Spark session that computes the output. Include this line in the script used for the Data Flow reference and the AIDP replay.

```python
print("DF2AIDP_SESSION_TIME_ZONE=" + spark.conf.get("spark.sql.session.timeZone"), flush=True)
```

When the Data Flow submission specifies `spark.sql.session.timeZone`, a notebook-scoped deployment applies it before launching the script. Verification compares the values observed on both services whenever the submission specifies a zone or the case sets `check_session_time_zone: true`. The Data Flow driver log must be readable through the profile and region used by `verify`.

## Find the implementation

| Task | Source |
| --- | --- |
| Read the submission, measure compatibility and assess the archive | [Source metadata](df2aidp/source.py), [target profile](df2aidp/target.py), [archive reader](df2aidp/archive.py), [planner](df2aidp/plan.py) |
| Rebuild wheels and deploy a job | [Artifact preparation](df2aidp/artifacts.py), [deployment](df2aidp/apply.py), [notebook launcher](df2aidp/notebook.py) |
| Bind outputs and record the comparison | [Parity case](df2aidp/parity.py), [verification](df2aidp/verify.py), [Spark runtime checks](df2aidp/verify_runtime.py) |

For runnable applications with synthetic inputs, open the worked examples. Each entry links to its Python script, the complete archive inventory, and a local output check. [Worked examples](examples/README.md)
