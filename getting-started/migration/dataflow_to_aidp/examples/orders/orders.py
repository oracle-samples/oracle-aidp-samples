"""Read order lines from JSON and write totals as Parquet."""

import argparse

from pyspark.sql import SparkSession, functions as F
from sample_pricing import total_cents


def main():
    parser = argparse.ArgumentParser(description=__doc__)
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
