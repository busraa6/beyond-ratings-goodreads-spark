"""Step 5: implicit ALS with exact top-K scoring.

conf = 1 for every shelf addition (standard implicit ALS), or with --weighted:
conf = 1 + w_read*is_read + w_rating*(rating >= 4) + w_review*is_reviewed,
where the signals are only used if date_updated is before the cutoff (limits leakage).

Exact scoring: the 200 highest-scoring books per eval user (over all books in training),
books already on the shelf removed, top 10 kept.

Usage: python src/05_als.py [--name interactions] [--pct 10] [--rank 32] [--blocks 10] [--weighted]
"""
import argparse

from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import executor_peak_memory, get_spark, measure, pq, set_parquet_root
from evaluation import CUTOFF, evaluate, load_split, top_k_excluding_seen

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--rank", type=int, default=32)
ap.add_argument("--reg", type=float, default=0.1)
ap.add_argument("--alpha", type=float, default=10.0)
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--blocks", type=int, default=10)
ap.add_argument("--weighted", action="store_true")
ap.add_argument("--w-read", type=float, default=1.0)
ap.add_argument("--w-rating", type=float, default=1.0)
ap.add_argument("--w-review", type=float, default=1.0)
ap.add_argument("--candidates", type=int, default=200)
ap.add_argument("--parquet-root", default=None, help="e.g. gs://bucket/parquet on Dataproc")
ap.add_argument("--workers", type=int, default=0, help="cluster workers, recorded in metrics (0 = local)")
ap.add_argument("--repeat", type=int, default=0, help="repeat index, recorded in metrics")
ap.add_argument("--shuffle-partitions", type=int, default=0, help="override spark.sql.shuffle.partitions (0 = keep)")
ap.add_argument("--storage", choices=["memory", "disk"], default="memory",
                help="memory: input cached, ALS blocks MEMORY_AND_DISK (Spark default); disk: no input cache, ALS blocks DISK_ONLY")
ap.add_argument("--no-scoring", action="store_true", help="train only (exact scoring of the full data is very slow)")
args = ap.parse_args()
set_parquet_root(args.parquet_root)

spark = get_spark("als")
if args.shuffle_partitions:
    spark.conf.set("spark.sql.shuffle.partitions", args.shuffle_partitions)
shuffle_partitions = int(spark.conf.get("spark.sql.shuffle.partitions"))
# Checkpoints are written every few ALS iterations: keep them on the cluster's HDFS, not on GCS (much slower).
on_gcs = (args.parquet_root or "").startswith("gs://")
spark.sparkContext.setCheckpointDir("hdfs:///tmp/als_checkpoints" if on_gcs else pq("_checkpoints"))
train, test = load_split(spark, args.name, args.pct)

if args.weighted:
    known = F.col("date_updated") < F.lit(CUTOFF)
    sig = lambda c: F.when(known & c, 1.0).otherwise(0.0)
    conf = (1 + args.w_read * sig(F.col("is_read")) + args.w_rating * sig(F.col("rating") >= 4)
            + args.w_review * sig(F.col("is_reviewed")))
else:
    conf = F.lit(1.0)
data = train.select("user_id", "book_id", conf.alias("conf"))
if args.storage == "memory":
    data = data.cache()

als = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True,
          rank=args.rank, regParam=args.reg, alpha=args.alpha, maxIter=args.iters,
          numUserBlocks=args.blocks, numItemBlocks=args.blocks, checkpointInterval=5,
          coldStartStrategy="drop", seed=42)
if args.storage == "disk":
    als = als.setIntermediateStorageLevel("DISK_ONLY").setFinalStorageLevel("DISK_ONLY")
cfg = dict(dataset=args.name, pct=args.pct, rank=args.rank, reg=args.reg, alpha=args.alpha,
           iters=args.iters, blocks=args.blocks, weighted=args.weighted, workers=args.workers, repeat=args.repeat,
           shuffle_partitions=shuffle_partitions, storage=args.storage)

with measure("als_train", **cfg) as m:
    m["train_rows"] = data.count()
    model = als.fit(data)
    m["_post"] = lambda: executor_peak_memory(spark)

if args.no_scoring:
    spark.stop()
    raise SystemExit(0)

with measure("als_exact_scoring", **cfg) as m:
    users = test.select("user_id").distinct()
    scored = (model.recommendForUserSubset(users, args.candidates)
                   .select("user_id", F.explode("recommendations").alias("r"))
                   .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score")))
    recs = top_k_excluding_seen(scored, train)
    m.update(evaluate(recs, test))
    m["_post"] = lambda: executor_peak_memory(spark)
spark.stop()
