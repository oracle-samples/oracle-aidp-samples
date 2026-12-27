# Data Flow migration worked examples

These applications use synthetic inputs. Each script links to the inventory of the dependency archive submitted alongside it. You can build every ZIP and plan its migration without an OCI account. Run the commands below from `getting-started/migration/dataflow_to_aidp` after installing the sample. [Installation and quick start](../README.md#try-the-order-pricing-example)

The dependency versions in these recipes are frozen to reproduce the sample outputs. Use these pins only for isolated tests. For a production migration, select supported versions, review current security advisories for the full dependency set, build a new archive, and compare it against a fresh reference. This applies in particular to the historical PyArrow, certifi, cryptography and pyOpenSSL versions in the CSV and Success examples.

| Application | Submitted Python script | Input and expected output | Dependency ZIP |
| --- | --- | --- | --- |
| Order pricing | [orders.py](orders/orders.py) | [Three order lines](orders/input.jsonl) · [Expected totals](#order-pricing) | [Archive inventory](orders/archive-contents.txt) |
| Timestamp-sensitive orders | [timestamps.py](timestamps/timestamps.py) | [Six timestamped orders](timestamps/input.jsonl) · [Expected rows in both zones](timestamps/expected.csv) | [Archive inventory](orders/archive-contents.txt) |
| [NumPy 1.26.4](#two-numpy-versions) | [numpy_orders.py](numpy_versions/numpy_orders.py) | [Four orders](numpy_versions/input.jsonl) · [Expected rows](numpy_versions/expected-1.26.4.jsonl) | [917 files](numpy_versions/archive-1.26.4.md) |
| [NumPy 2.2.6](#two-numpy-versions) | [numpy_orders.py](numpy_versions/numpy_orders.py) | [Same four orders](numpy_versions/input.jsonl) · [Expected rows](numpy_versions/expected-2.2.6.jsonl) | [1,006 files](numpy_versions/archive-2.2.6.md) |
| [CSV to Parquet](#csv-to-parquet) | [csv_to_parquet.py](csv_to_parquet/csv_to_parquet.py) | [100 invoice lines](csv_to_parquet/input.csv) · [Expected rows](csv_to_parquet/expected.jsonl) | [4,580 files](csv_to_parquet/archive-inventory.md) |
| [Random forest](#random-forest) | [random_forest.py](random_forest/random_forest.py) · [Application helper](random_forest/sample_forest_features.py) | [Training and held-out machines](random_forest/input.csv) · [Expected predictions](random_forest/expected.jsonl) | [921 files](random_forest/archive-inventory.md) |
| [GraphFrames](#graphframes) | [graph_degrees.py](graph_degrees/graph_degrees.py) | [Vertices and edges](graph_degrees/input.jsonl) · [Expected degrees](graph_degrees/expected.jsonl) | [931 files](graph_degrees/archive-inventory.md) |
| [Success model](#success-model) | [success_model.py](success/success_model.py) | [Six messages](success/input.jsonl) · [Expected SDK results](success/expected.jsonl) | [16,040 files and ten package pins](success/archive-inventory.md) |

## Build and inspect the shared archive

```bash
python examples/orders/build_archive.py work/archive.zip
python -m zipfile -l work/archive.zip
```

The order-pricing and timestamp examples share a nine-file ZIP. Two files are the pricing and quantity modules, six record how those distributions were installed, and one is the original quantity wheel. Data Flow receives the application script separately. Both scripts use the pricing module, which imports the quantity module. [Archive builder](orders/build_archive.py) · [Full member paths](orders/archive-contents.txt) · [Pricing module](orders/sample_pricing.py) · [Quantity module](orders/sample_units.py)

| Distribution | What AIDP uses |
| --- | --- |
| `sample-units==1.0.0` | The compatible `sample_units-1.0.0-py3-none-any.whl` copied from the ZIP. |
| `sample-pricing==1.0.0` | The `sample_pricing-1.0.0-py3-none-any.whl` that `apply` reconstructs from the installed module and its metadata. |

## Order pricing

```bash
df2aidp plan --run examples/orders/run.json --script examples/orders/orders.py \
  --archive work/archive.zip --target examples/orders/target.yaml \
  --library-scope cluster --out work/orders-cluster
python -m unittest discover -s tests -p test_orders_example.py
```

The three input lines produce `(A, 250)`, `(B, 120)` and `(B, 120)`, in cents. The local check builds the archive, checks its inventory, and imports the wheels prepared for both cluster and notebook scope. It checks both copies of the repeated line. [Checks](../tests/test_orders_example.py) · [Synthetic run](orders/run.json) · [Verification case](orders/parity.yaml)

To run the submitted script itself with local Spark, pass the two sample modules to the workers and choose a fresh output directory for each run.

```bash
export PYSPARK_PYTHON="$(python -c 'import sys; print(sys.executable)')"
spark-submit --master 'local[2]' \
  --py-files examples/orders/sample_units.py,examples/orders/sample_pricing.py \
  examples/orders/orders.py --input examples/orders/input.jsonl --output work/orders-output
```

## Timestamp-sensitive orders

```bash
df2aidp plan --run examples/timestamps/run.json --script examples/timestamps/timestamps.py \
  --archive work/archive.zip --target examples/orders/target.yaml \
  --library-scope notebook --out work/timestamps-notebook
```

The run export sets `spark.sql.session.timeZone` to `America/Los_Angeles`. The notebook plan records that setting and the script prints the effective value from the Spark session that writes the output. For example, the first order falls on February 1 in UTC and January 31 in Los Angeles. [Synthetic run](timestamps/run.json) · [Expected rows](timestamps/expected.csv) · [Verification case](timestamps/parity.yaml)

To compare the outputs locally, use Spark 3.5 with the sample's Python environment. The check runs the script twice in each zone, writes to fresh temporary directories, and compares each row to the published expectations. Each same-zone comparison should match all six rows. Switching zones should change all six local timestamps and preserve the amounts. [Spark output check](../tests/spark_time_zone_smoke.py)

```bash
export PYSPARK_PYTHON="$(python -c 'import sys; print(sys.executable)')"
spark-submit --master 'local[2]' tests/spark_time_zone_smoke.py
```

## Prepare and replay a sample

Choose a case and its submitted script from this table. The two NumPy cases use the same script with different archives.

| `CASE` | `SCRIPT` |
| --- | --- |
| `numpy-1.26.4` or `numpy-2.2.6` | `examples/numpy_versions/numpy_orders.py` |
| `csv-to-parquet` | `examples/csv_to_parquet/csv_to_parquet.py` |
| `random-forest` | `examples/random_forest/random_forest.py` |
| `graphframes` | `examples/graph_degrees/graph_degrees.py` |
| `success` | `examples/success/success_model.py` |

```bash
CASE=csv-to-parquet
SCRIPT=examples/csv_to_parquet/csv_to_parquet.py
WORK="work/$CASE"
python examples/prepare.py "$CASE" --out "$WORK"
df2aidp plan --run "$WORK/run.json" --script "$SCRIPT" --archive "$WORK/archive.zip" \
  --target "$WORK/target.json" --library-scope notebook --out "$WORK/plan"
```

The builder downloads the pinned public releases on first use and verifies their SHA-256 hashes. It writes the ZIP, the full plain-text inventory, a synthetic run export, a target profile and an output comparison case. Add `--offline` to rebuild from the populated cache in `work/downloads`. The example target describes Linux x86-64 CPython 3.11 with glibc 2.28 or later. [Builder](prepare.py) · [Release files and hashes](public-releases.json) · [Case definitions](workloads.json)

To execute the Linux wheels locally, use Linux AMD64, CPython 3.11 with `venv`, Java 17, and Spark 3.5 with Scala 2.12. Put `spark-submit` on `PATH` and run this command after planning. Each replay creates an isolated Python environment, installs the planned wheels offline, checks imports on the driver and local Spark workers, and runs the entry script. It compares the Parquet schema and every row, including duplicates, with the published expectation. Choose a fresh output directory for each replay. [Replay launcher](replay_local.py) · [Import and output checks](local_spark_check.py)

```bash
python examples/replay_local.py "$CASE" --prepared "$WORK" --output "$WORK/output-01"
```

### Compare with your own Data Flow reference

Submit the listed Python script and its ZIP to your own Data Flow application. Use the arguments in the generated `run.json` with your synthetic input and reference output locations. For NumPy, keep the matching `--numpy-version` argument. After the run succeeds, retain its output and set `DF_RUN_JSON` to the actual run export.

Set `TARGET_JSON` to a copy of the target profile with your deployment identifiers and runtime settings. Set `PARITY_JSON` to a copy of the generated `parity.json` with the reference output and a separate writable test root. It already names the imports and binds the output to argument 3. Set `AIDP_PROFILE` and `AIDP_REGION` for the destination and give `ATTEMPT` a new label for a fresh sink. [Target and verification settings](../implementation-and-usage.md)

```bash
df2aidp plan --run "$DF_RUN_JSON" --script "$SCRIPT" --archive "$WORK/archive.zip" \
  --target "$TARGET_JSON" --library-scope notebook --out "$WORK/deployment"
df2aidp apply "$WORK/deployment/plan.json" --source "$DF_RUN_JSON" \
  --script "$SCRIPT" --archive "$WORK/archive.zip" --profile "$AIDP_PROFILE" --region "$AIDP_REGION"
df2aidp verify "$WORK/deployment/plan.json" --reference-run "$DF_RUN_JSON" \
  --case "$PARITY_JSON" --attempt "$ATTEMPT" --profile "$AIDP_PROFILE" --region "$AIDP_REGION"
```

For the two NumPy jobs, use separate test roots and reference runs so each comparison uses the matching version.

## Two NumPy versions

Each archive carries one original native wheel and its matching installed files. The same script scores four orders on Spark workers and checks the NumPy version on the driver and workers. The scores are 2, 19, 10 and 13 under both versions. Adding a Python float to a NumPy float32 scalar produces `float64` under 1.26.4 and `float32` under 2.2.6. [Script](numpy_versions/numpy_orders.py) · [1.26.4 inventory](numpy_versions/archive-1.26.4.md) · [2.2.6 inventory](numpy_versions/archive-2.2.6.md) · [NumPy promotion changes](https://numpy.org/doc/2.0/numpy_2_0_migration_guide.html#changes-to-numpy-data-type-promotion)

Prepare and plan both cases first. To exercise version isolation locally, start these commands together in Bash. Each process uses its own environment and sink. On AIDP, choose notebook scope for both plans and deploy them as separate jobs on the same cluster.

```bash
python examples/replay_local.py numpy-1.26.4 --prepared work/numpy-1.26.4 --output work/numpy-1.26.4/pair-01 &
first=$!
python examples/replay_local.py numpy-2.2.6 --prepared work/numpy-2.2.6 --output work/numpy-2.2.6/pair-01 &
second=$!
status=0
wait "$first" || status=1
wait "$second" || status=1
test "$status" -eq 0
```

## CSV to Parquet

The script reads 100 synthetic invoice lines with an explicit schema and multiplies quantities by unit prices in an Arrow-backed pandas UDF. The plan reuses the Linux wheels for NumPy 2.4.6, pandas 2.2.2 and PyArrow 16.1.0 and reconstructs their four Python dependencies. The expected Parquet result includes both copies of invoice line 17. [Script](csv_to_parquet/csv_to_parquet.py) · [Archive inventory](csv_to_parquet/archive-inventory.md) · [All expected rows](csv_to_parquet/expected.jsonl)

## Random forest

The script trains a seeded Spark ML regression forest on 12 synthetic machines and scores four held-out machines. Its error calculation imports an application-specific module on the workers. The plan reconstructs `sample_forest_features-1.0.0-py3-none-any.whl` from the archived module and its distribution record, and reuses the NumPy 1.26.4 wheel. The four expected absolute errors are 1, 2, 0 and 3. [Script](random_forest/random_forest.py) · [Helper source](random_forest/sample_forest_features.py) · [Archive inventory](random_forest/archive-inventory.md) · [Expected predictions](random_forest/expected.jsonl)

## GraphFrames

The ZIP pairs the GraphFrames 0.8.3 Python binding with the JVM JAR from the same Spark 3.5 and Scala 2.12 release. The plan reconstructs the binding and reuses NumPy 1.26.4. The local replay adds the JAR to Spark and checks the loaded class and file hash. For AIDP, register the JAR on your cluster and set `provided_jars` in your target profile to its actual workspace path, SHA-256, Spark version and Scala binary version before planning. The four expected degrees include both parallel edges and the isolated stop. [Script](graph_degrees/graph_degrees.py) · [Archive inventory](graph_degrees/archive-inventory.md) · [Expected degrees](graph_degrees/expected.jsonl) · [Upstream release](https://github.com/graphframes/graphframes/tree/v0.8.3)

## Success model

The script constructs the public OCI SDK's `Success` model on Spark workers, updates each message, serializes it, and compares it with the original object. Six cases cover empty, null, unchanged and Unicode messages. The plan reconstructs eight Python wheels and reuses the AMD64 wheels for cffi and cryptography. All model operations use local objects. [Script](success/success_model.py) · [Ten-package archive inventory](success/archive-inventory.md) · [Expected results](success/expected.jsonl)
