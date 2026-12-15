"""Exercise CSV output parity with real Spark readers and multiple part files."""

import os
from pathlib import Path
import tempfile
import unittest

from df2aidp.verify_runtime import compare_output


@unittest.skipUnless(os.environ.get("DF2AIDP_SPARK_TEST"), "set DF2AIDP_SPARK_TEST with PySpark and Java installed")
class CsvSparkTest(unittest.TestCase):
    def test_headers_file_layout_duplicates_and_leading_zeroes(self):
        from pyspark.sql import SparkSession

        spark = (SparkSession.builder.master("local[2]").appName("df2aidp-csv-test")
                 .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", 2).getOrCreate())
        self.addCleanup(spark.stop)
        spark.sparkContext.setLogLevel("ERROR")
        with tempfile.TemporaryDirectory() as directory:
            for header in (False, True):
                with self.subTest(header=header):
                    root = Path(directory) / str(header)
                    reference, replay = root / "reference", root / "test"
                    reference.mkdir(parents=True)
                    replay.mkdir()
                    prefix = "code\n" if header else ""
                    (reference / "part-0.csv").write_text(prefix + "007\n7\n")
                    (reference / "part-1.csv").write_text(prefix + "007\n")
                    part = replay / "part-0.csv"
                    part.write_text(prefix + "7\n007\n007\n")
                    output = {"format": "csv", "reference": str(reference), "test": str(replay), "partition_by": []}
                    if header:
                        output["header"] = True
                    match = compare_output(spark, output)
                    self.assertTrue(match["passed"], match)
                    self.assertEqual((match["reference_rows"], match["test_rows"]), (3, 3))
                    part.write_text(prefix + "7\n007\n7\n")
                    different = compare_output(spark, output)
                    self.assertFalse(different["passed"])
                    self.assertEqual((different["reference_only"], different["test_only"]), (1, 1))
