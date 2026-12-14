"""Score synthetic orders with the NumPy version selected for one notebook.

Submit this script separately from either dependency ZIP. Each ZIP contains
one native NumPy wheel and its installed files. See the inventories for
[NumPy 1.26.4](archive-1.26.4.txt) and [NumPy 2.2.6](archive-2.2.6.txt).
input.jsonl supplies the same orders for both runs.
"""

import argparse

from pyspark.sql import SparkSession


def numpy_signature(expected):
    import numpy as np

    if np.__version__ != expected:
        raise ValueError(f"Expected NumPy {expected}, imported {np.__version__}")
    return np.__version__, str((np.float32(1.25) + 0.5).dtype)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--numpy-version", required=True, choices=["1.26.4", "2.2.6"])
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    expected = args.numpy_version
    driver = numpy_signature(expected)
    print(f"Driver NumPy {driver[0]}, scalar result {driver[1]}", flush=True)

    def score_partition(rows):
        import numpy as np

        worker = numpy_signature(expected)
        if worker != driver:
            raise ValueError(f"Driver {driver} and worker {worker} differ")
        for row in rows:
            score = int(np.dot([row.standard_units, row.express_units], [2, 5]))
            yield row.order_id, score, *worker

    orders = spark.read.schema("order_id string, standard_units int, express_units int").json(args.input)
    scores = orders.rdd.mapPartitions(score_partition)
    spark.createDataFrame(scores, "order_id string, score long, numpy_version string, result_dtype string") \
        .write.mode("errorifexists").parquet(args.output)


if __name__ == "__main__":
    main()
