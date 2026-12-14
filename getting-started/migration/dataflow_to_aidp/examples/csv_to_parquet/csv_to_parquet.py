"""Convert 100 synthetic invoice lines to typed Parquet using an Arrow-backed pandas UDF.

Submit csv_to_parquet.py with input.csv. The ZIP supplies NumPy, pandas,
PyArrow and their Python dependencies. [Full archive inventory](archive-contents.txt).
expected.jsonl records all 100 output rows, including one repeated line.
"""

import argparse

from pyspark.sql import SparkSession, functions as F


def main():
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.compute as pc

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()

    @F.pandas_udf("long")
    def amount(quantity, unit_cents):
        cents = pc.multiply(pa.array(quantity), pa.array(unit_cents))
        return pd.Series(cents.to_numpy(), dtype=np.int64)

    invoices = spark.read.schema("line_id int, item string, quantity long, unit_cents long") \
        .option("header", True).option("mode", "FAILFAST").csv(args.input)
    invoices.select("line_id", "item", amount("quantity", "unit_cents").alias("amount_cents")) \
        .write.mode("errorifexists").parquet(args.output)


if __name__ == "__main__":
    main()
