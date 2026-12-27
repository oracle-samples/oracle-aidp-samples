# Migrate a Python Data Flow job to AIDP

Use `df2aidp` to find out how a Python batch job’s dependencies will run on Oracle AI Data Platform Workbench. The sample starts with an exported OCI Data Flow run, its original Python script and its dependency archive. You can run the planning example on a laptop. Deployment and verification use an existing AIDP workspace and cluster.

## Try the order-pricing example

Run these commands from the repository root with Python 3.9 or later. The example builds an archive from the two small Python modules in this directory and plans a migration using a synthetic Data Flow run. All inputs for this plan are local files.

```bash
cd getting-started/migration/dataflow_to_aidp
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
python examples/orders/build_archive.py work/archive.zip
df2aidp plan --run examples/orders/run.json --script examples/orders/orders.py \
  --archive work/archive.zip --target examples/orders/target.yaml \
  --library-scope notebook --out work/notebook
```

The plan is saved to `work/notebook/plan.json`. For this archive it reports two decisions.

| Distribution | What the planner finds | Decision |
| --- | --- | --- |
| `sample-units==1.0.0` | The original Python wheel matches the target and the copy installed in the archive. | Reuse the wheel. |
| `sample-pricing==1.0.0` | The installed Python module has a complete distribution record with file hashes. | Reconstruct a wheel. |

The original script multiplies quantities by unit prices in cents. The three example order lines produce `(A, 250)`, `(B, 120)` and `(B, 120)`. The repeated line makes a duplicate lost during replay visible in the comparison. [Original script](examples/orders/orders.py) · [Input rows](examples/orders/input.jsonl) · [Archive inventory](examples/orders/archive-contents.txt) · [Verification case](examples/orders/parity.yaml)

The timestamp example uses the same libraries and adds a local date and time to each order. Its six input rows cross midnight and both Los Angeles daylight-saving transitions. The worked examples link each script to its archive, its expected rows and the commands that check them. [Worked examples](examples/README.md)

To try native wheels, a reconstructed application package or a Python library backed by a JVM JAR, use the six additional archive recipes. They cover two NumPy versions, CSV to Parquet, random forest, GraphFrames and the OCI SDK Success model. Each recipe includes synthetic data and a complete inventory of its ZIP. [Build and replay a sample](examples/README.md#prepare-and-replay-a-sample)

## Use your own Data Flow run

Choose the Python library scope during `plan`. Use `cluster` to share packages across workloads on the cluster, or `notebook` to give the notebook its own dependencies. When your plan is ready, `apply` creates an unscheduled AIDP job for the original script. Then `verify` checks driver and executor imports and compares the replay’s test output with your recorded Data Flow output. The guide includes the target profile, output bindings and commands for all three steps. [Implementation and usage guide](implementation-and-usage.md)

## Run the checks locally

An earlier live pilot ran `plan`, `apply` and `verify` against successful OCI Data Flow runs and an AIDP workspace. In cluster scope, a Python task used a registered, reconstructed wheel and reproduced the reference output. In notebook scope, the pilot checked driver and executor imports and compared fresh sinks with Data Flow, including concurrent notebooks using different NumPy versions or session time zones. The public fixtures use synthetic inputs and expected rows for repeatable local validation.

From the sample directory, use the environment created above. The tests exercise archive handling, wheel reconstruction, both library scopes and output verification. The service tests use in-memory responses. The orders test also imports both wheels prepared for the example and checks the three order lines.

```bash
python -m unittest discover -s tests
```

Run this suite locally. Two OCI CLI tests use a POSIX executable fixture and skip on Windows. Set `DF2AIDP_SAMPLE_CACHE` to the populated public release cache to rebuild all six dependency archives offline. With local PySpark 3.5 and Java 17 installed, set `DF2AIDP_SPARK_TEST=1` to exercise CSV headers, duplicates, leading zeroes and differing part-file counts. For the official Data Flow packager regression, set `DF2AIDP_PACKAGER_ARCHIVE` to the ZIP produced by the fixture recipe. [Packager test](tests/fixtures/README.md)
