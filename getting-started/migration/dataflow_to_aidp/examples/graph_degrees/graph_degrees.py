"""Count incident edges at each stop in a synthetic transport network.

Submit graph_degrees.py with input.jsonl. The ZIP supplies the GraphFrames
Python binding and its matching Spark 3.5 / Scala 2.12 JAR, plus NumPy.
[Full archive inventory](archive-contents.txt). Isolated stops have degree zero.
"""

import argparse

from graphframes import GraphFrame
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    stops = spark.read.schema("id string, neighbors array<string>").json(args.input)
    vertices = stops.select("id")
    edges = stops.select(F.col("id").alias("src"), F.explode("neighbors").alias("dst"))
    graph = GraphFrame(vertices, edges)
    vertices.join(graph.degrees, "id", "left").fillna(0, ["degree"]) \
        .write.mode("errorifexists").parquet(args.output)


if __name__ == "__main__":
    main()
