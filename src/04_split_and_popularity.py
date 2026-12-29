"""Step 4: build the time-based split and evaluate the popularity baseline.

Popularity = the books most often added in the two months before the cutoff; each eval user gets the
top 10 of these that are not already on their training shelf.

Usage: python src/04_split_and_popularity.py [--name interactions] [--pct 10]
"""
import argparse

from pyspark.sql import functions as F

from common import get_spark, measure, set_parquet_root
from evaluation import CUTOFF, build_split, evaluate, load_split, top_k_excluding_seen

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--window-days", type=int, default=62)
ap.add_argument("--parquet-root", default=None, help="e.g. gs://bucket/parquet on Dataproc")
ap.add_argument("--workers", type=int, default=0)
args = ap.parse_args()
set_parquet_root(args.parquet_root)

spark = get_spark("split_popularity")
with measure("build_split", dataset=args.name, pct=args.pct, cutoff=CUTOFF, workers=args.workers) as m:
    m.update(build_split(spark, args.name, args.pct))

train, test = load_split(spark, args.name, args.pct)
with measure("popularity_baseline", dataset=args.name, pct=args.pct, workers=args.workers) as m:
    recent = train.filter(F.col("date_added") >= F.date_sub(F.lit(CUTOFF), args.window_days))
    top = (recent.groupBy("book_id").agg(F.count("*").alias("score"))
                 .orderBy(F.col("score").desc()).limit(200))
    users = test.select("user_id").distinct()
    scored = users.crossJoin(F.broadcast(top))
    recs = top_k_excluding_seen(scored, train)
    m.update(evaluate(recs, test))
spark.stop()
