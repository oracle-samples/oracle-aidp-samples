"""Run examples/timestamps/timestamps.py in two time zones with local Spark.

The application uses sample_pricing.py and sample_units.py from the shared
archive listed in examples/orders/archive-contents.txt. This check distributes
the same two source files to local Spark workers and compares fresh Parquet
directories with the expected rows in examples/timestamps/expected.csv.
"""

import csv
import io
import runpy
import sys
import tempfile
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession

from df2aidp.source import SESSION_TIME_ZONE
from df2aidp.spark_conf import observed_zone
from df2aidp.verify_runtime import compare_output


EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
TIMESTAMPS = EXAMPLES / "timestamps"
SCRIPT = TIMESTAMPS / "timestamps.py"
ZONES = {"utc": "UTC", "los_angeles": "America/Los_Angeles"}


def expected_rows(column):
    with (TIMESTAMPS / "expected.csv").open(newline="") as source:
        return sorted((row["event_id"], *row[column].split(), int(row["amount_cents"]))
                      for row in csv.DictReader(source))


def write_events(spark, sink, column):
    zone = ZONES[column]
    spark.conf.set(SESSION_TIME_ZONE, zone)
    stdout = io.StringIO()
    argv = [str(SCRIPT), "--input", str(TIMESTAMPS / "input.jsonl"), "--output", str(sink)]
    with redirect_stdout(stdout), patch.object(sys, "argv", argv):
        runpy.run_path(str(SCRIPT), run_name="__main__")
    assert observed_zone(stdout.getvalue().splitlines()) == zone
    rows = spark.read.parquet(str(sink)).select("event_id", "local_day", "local_time", "amount_cents").collect()
    assert sorted(tuple(row) for row in rows) == expected_rows(column)


def compare(spark, reference, replay, differences):
    result = compare_output(spark, {
        "format": "parquet", "reference": str(reference), "test": str(replay), "partition_by": ["local_day"],
    })
    assert result["schema_matches"] and result["reference_rows"] == result["test_rows"] == 6, result
    assert result["reference_only"] == result["test_only"] == differences, result
    assert result["passed"] == (differences == 0), result
    print(f"{reference.name} vs {replay.name}: {differences} differing rows on each side")


if __name__ == "__main__":
    spark = SparkSession.builder.config("spark.sql.shuffle.partitions", "2").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for module in ("sample_units.py", "sample_pricing.py"):
            spark.sparkContext.addPyFile(str(EXAMPLES / "orders" / module))
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            for column in ZONES:
                reference, replay = work / (column + "-reference"), work / (column + "-replay")
                write_events(spark, reference, column)
                write_events(spark, replay, column)
                compare(spark, reference, replay, 0)
            compare(spark, work / "utc-reference", work / "los_angeles-replay", 6)
    finally:
        spark.stop()
