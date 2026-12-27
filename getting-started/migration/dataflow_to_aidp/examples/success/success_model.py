"""Update and serialize OCI SDK Success objects on Spark workers without a service call.

Submit success_model.py with input.jsonl. The ZIP supplies OCI SDK 2.160.2
and nine dependencies, including the native cffi and cryptography wheels.
[Success archive inventory](archive-inventory.md).
"""

import argparse

from pyspark.sql import SparkSession


def exercise(rows):
    from oci.log_analytics.models import Success
    from oci.util import to_dict

    for row in rows:
        model = Success(message=row.initial)
        original = Success(message=row.initial)
        model.message = row.replacement
        yield row.case_id, original.message, model.message, to_dict(model)["message"], model == original


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    cases = spark.read.schema("case_id int, initial string, replacement string").json(args.input)
    results = cases.rdd.mapPartitions(exercise)
    schema = "case_id int, initial string, updated string, serialized string, equal_to_original boolean"
    spark.createDataFrame(results, schema).write.mode("errorifexists").parquet(args.output)


if __name__ == "__main__":
    main()
