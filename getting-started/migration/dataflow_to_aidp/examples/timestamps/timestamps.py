"""Price six sample orders and record their local day and time in Parquet.

Submit timestamps.py with its own input.jsonl. The dependency ZIP is built by
../orders/build_archive.py. It contains sample_pricing.py, sample_units.py,
their distribution metadata and the original sample_units wheel. The exact
member paths are in the [archive inventory](../orders/archive-contents.txt). expected.csv lists the
output for UTC and America/Los_Angeles.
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
    print("DF2AIDP_SESSION_TIME_ZONE=" + spark.conf.get("spark.sql.session.timeZone"), flush=True)
    events = spark.read.schema("event_id STRING, instant STRING, quantity LONG, unit_price_cents LONG").json(args.input)
    timestamp = F.to_timestamp("instant")
    price = F.udf(total_cents, "long")
    events.select(
        "event_id",
        F.date_format(timestamp, "yyyy-MM-dd").alias("local_day"),
        F.date_format(timestamp, "HH:mm:ss").alias("local_time"),
        price("quantity", "unit_price_cents").alias("amount_cents"),
    ).write.mode("errorifexists").parquet(args.output)


if __name__ == "__main__":
    main()
