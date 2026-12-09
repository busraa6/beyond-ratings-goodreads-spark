"""Check of the 200-item shortlist used by the evaluation.

Scoring keeps the 200 best books per user and then removes books already on the user's shelf. If 191 or more of
the 200 are already shelved, fewer than 10 recommendations remain. This script counts how often that happens for
the popularity baseline and for implicit ALS (rank 32, 10 blocks, seed 42: the same model as Table I).

Usage: python src/07_shortlist_check.py [--pct 10] [--candidates 200]
"""
import argparse

from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import get_spark, log_metric, pq, set_parquet_root
from evaluation import CUTOFF, load_split, top_k_excluding_seen

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--candidates", type=int, default=200)
ap.add_argument("--window-days", type=int, default=62)
ap.add_argument("--parquet-root", default=None)
args = ap.parse_args()
set_parquet_root(args.parquet_root)

spark = get_spark("shortlist_check")
spark.sparkContext.setCheckpointDir(pq("_checkpoints"))
train, test = load_split(spark, args.name, args.pct)
users = test.select("user_id").distinct().cache()
n_users = users.count()


def coverage(model_name, scored):
    """Number of recommendations left per eval user after removing shelved books."""
    recs = top_k_excluding_seen(scored, train)
    per_user = users.join(recs.groupBy("user_id").agg(F.count("*").alias("n")), "user_id", "left").fillna(0)
    r = per_user.agg(F.sum(F.when(F.col("n") < 10, 1).otherwise(0)).alias("short"),
                     F.sum(F.when(F.col("n") == 0, 1).otherwise(0)).alias("empty"),
                     F.avg("n").alias("mean_n"), F.min("n").alias("min_n")).first()
    log_metric("shortlist_check", dataset=args.name, pct=args.pct, model=model_name, candidates=args.candidates,
               eval_users=n_users, users_below_10=int(r.short), share_below_10=round(r.short / n_users, 5),
               users_with_0=int(r.empty), mean_recs=round(r.mean_n, 3), min_recs=int(r.min_n))


# popularity: the most added books in the two months before the cutoff (same as 04_split_and_popularity.py)
recent = train.filter(F.col("date_added") >= F.date_sub(F.lit(CUTOFF), args.window_days))
top = (recent.groupBy("book_id").agg(F.count("*").alias("score"))
             .orderBy(F.col("score").desc()).limit(args.candidates))
coverage("popularity", users.crossJoin(F.broadcast(top)))

data = train.select("user_id", "book_id", F.lit(1.0).alias("conf")).cache()
als = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True, rank=32, regParam=0.1,
          alpha=10.0, maxIter=10, numUserBlocks=10, numItemBlocks=10, checkpointInterval=5,
          coldStartStrategy="drop", seed=42)
model = als.fit(data)
scored = (model.recommendForUserSubset(users, args.candidates)
               .select("user_id", F.explode("recommendations").alias("r"))
               .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score")))
coverage("implicit_als", scored)
spark.stop()
