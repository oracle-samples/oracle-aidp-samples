# Data Flow migration worked examples

Both applications run on synthetic order data. Build their shared archive locally and use the sample run exports to try `df2aidp plan` without an OCI account. Run the commands below from `getting-started/migration/dataflow_to_aidp` after installing the sample. [Installation and quick start](../README.md#try-the-order-pricing-example)

| Application | Submitted Python script | Input and expected output | Dependency ZIP |
| --- | --- | --- | --- |
| Order pricing | [orders.py](orders/orders.py) | [Three order lines](orders/input.jsonl) · [Expected totals](#order-pricing) | [Archive inventory](orders/archive-contents.txt) |
| Timestamp-sensitive orders | [timestamps.py](timestamps/timestamps.py) | [Six timestamped orders](timestamps/input.jsonl) · [Expected rows in both zones](timestamps/expected.csv) | [Archive inventory](orders/archive-contents.txt) |

## Build and inspect the shared archive

```bash
python examples/orders/build_archive.py work/archive.zip
python -m zipfile -l work/archive.zip
```

The ZIP contains nine files. Two are the pricing and quantity modules, six record how those distributions were installed, and one is the original quantity wheel. Data Flow receives the application script separately. Both scripts use the pricing module, which imports the quantity module. [Archive builder](orders/build_archive.py) · [Full member paths](orders/archive-contents.txt) · [Pricing module](orders/sample_pricing.py) · [Quantity module](orders/sample_units.py)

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

To deploy either application, use your own successful Data Flow run, target cluster, input, reference output and writable test location. The guide shows how to run `apply` and `verify` with those values. [Implementation and usage guide](../implementation-and-usage.md#apply-the-plan)
