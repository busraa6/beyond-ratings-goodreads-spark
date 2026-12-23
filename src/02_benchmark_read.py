"""Step 2: read benchmark, gzip JSON vs Parquet.

Two queries on each format:
  q_count  : count(*)                                  (full scan)
  q_agg    : avg rating and read rate per is_read flag (touches 2 columns)
The gzip file is read by a single task and is slow, so it is repeated fewer times by default.

Usage: python src/02_benchmark_read.py [--name interactions] [--gz FILE] [--repeats 5] [--gz-repeats 1]
"""
import argparse

from pyspark.sql import functions as F

from common import RAW, get_spark, measure, pq

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--gz", default="goodreads_interactions_dedup.json.gz")
ap.add_argument("--repeats", type=int, default=5)
ap.add_argument("--gz-repeats", type=int, default=1)
args = ap.parse_args()

SCHEMA = "user_id STRING, book_id STRING, is_read BOOLEAN, rating INT"

QUERIES = {
    "q_count": lambda df: df.count(),
    "q_agg": lambda df: df.groupBy("is_read").agg(F.avg("rating"), F.count("*")).collect(),
}

spark = get_spark("benchmark_read")
sources = {
    "parquet": (lambda: spark.read.parquet(pq(args.name)), args.repeats),
    "gzip_json": (lambda: spark.read.schema(SCHEMA).json(str(RAW / args.gz)), args.gz_repeats),
}
for fmt, (load, reps) in sources.items():
    for q, run in QUERIES.items():
        for r in range(reps):
            with measure("read_benchmark", dataset=args.name, format=fmt, query=q, repeat=r,
                         partitions=load().rdd.getNumPartitions()):
                run(load())
spark.stop()
