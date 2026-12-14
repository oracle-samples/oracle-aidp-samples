"""Run the live timestamp fixture and its output comparator with local Spark."""

from contextlib import redirect_stdout
import io
from pathlib import Path
import runpy
import sys
import tempfile
from unittest.mock import patch

from pyspark.sql import SparkSession

from df2aidp.source import SESSION_TIME_ZONE
from df2aidp.spark_conf import observed_zone
from df2aidp.verify_runtime import compare_output
from live.session_time_zone import DATA, PACIFIC, SCRIPT, expected_rows


def write_events(spark, sink, zone):
    spark.conf.set(SESSION_TIME_ZONE, zone)
    stdout = io.StringIO()
    with redirect_stdout(stdout), patch.object(sys, "argv", [str(SCRIPT), "--input", str(DATA), "--output", sink]):
        runpy.run_path(str(SCRIPT), run_name="__main__")
    assert observed_zone(stdout.getvalue().splitlines()) == zone
    assert sorted(tuple(row) for row in spark.read.parquet(sink).collect()) == expected_rows(zone)


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as directory:
            target = str(Path(directory) / "replay")
            write_events(spark, target, "UTC")
            for label, zone, differences in [("match", "UTC", 0), ("mismatch", PACIFIC, 6)]:
                reference = str(Path(directory) / label)
                write_events(spark, reference, zone)
                result = compare_output(spark, {"format": "parquet", "reference": reference, "test": target,
                                                "partition_by": ["local_day"]})
                assert result["schema_matches"] and result["reference_rows"] == result["test_rows"] == 6, result
                assert result["reference_only"] == result["test_only"] == differences, result
                assert result["passed"] == (differences == 0), result
                print(f"{label}: {zone} vs UTC, {differences} rows on each side")
    finally:
        spark.stop()
