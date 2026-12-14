"""Train a seeded Spark ML random forest and score four held-out synthetic machines.

Submit random_forest.py with input.csv. The ZIP provides sample_forest_features.py
as installed source and NumPy as an AMD64 wheel. [Full archive inventory](archive-contents.txt).
The split column in the CSV keeps training and prediction rows fixed.
"""

import argparse

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import SparkSession, functions as F
from sample_forest_features import absolute_error


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    machines = spark.read.schema("sample_id string, capacity double, actual double, split string") \
        .option("header", True).csv(args.input)
    features = VectorAssembler(inputCols=["capacity"], outputCol="features").transform(machines)
    training = features.where(F.col("split") == "train").coalesce(1).sortWithinPartitions("sample_id")
    forest = RandomForestRegressor(labelCol="actual", numTrees=5, maxDepth=3, seed=17,
                                   bootstrap=False, subsamplingRate=1.0, featureSubsetStrategy="all")
    held_out = features.where(F.col("split") == "test")
    predictions = forest.fit(training).transform(held_out)
    error = F.udf(absolute_error, "double")
    predictions.select("sample_id", "actual", "prediction", error("actual", "prediction").alias("absolute_error")) \
        .write.mode("errorifexists").parquet(args.output)


if __name__ == "__main__":
    main()
