"""Read order lines from input.jsonl and write one Parquet row per line.

Submit orders.py as the entry script. Its archive.zip supplies sample_pricing.py
and sample_units.py under python/lib/python3.11/site-packages/ and the original
sample_units wheel under python/lib/user/. See the [archive inventory](archive-contents.txt)
for the full member list. build_archive.py builds the ZIP from those two
modules. Each row keeps its order ID, including repeated IDs.
"""

import argparse

from pyspark.sql import SparkSession, functions as F
from sample_pricing import total_cents


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    orders = spark.read.schema("order_id STRING, quantity LONG, unit_price_cents LONG").json(args.input)
    price = F.udf(total_cents, "long")
    totals = orders.select("order_id", price("quantity", "unit_price_cents").alias("amount_cents"))
    totals.write.mode("errorifexists").parquet(args.output)


if __name__ == "__main__":
    main()
