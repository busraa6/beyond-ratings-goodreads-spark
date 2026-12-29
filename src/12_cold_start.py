"""Step 12: cold-start users, evaluated separately as the proposal planned.

Cold-start users are the sampled users who added books after the cutoff but have no shelf additions before it,
so ALS has no vector for them. They get the popularity list (the books added most in the --window-days before the
cutoff). Their targets follow the same rule as build_split: books added after the cutoff that appear in the
training data (a cold-start user has no earlier shelf, so nothing is filtered out).

Reads the full interactions Parquet (not the saved split, which keeps only users with history). Only the columns
user_id, book_id and date_added are read.

Usage: python src/12_cold_start.py --pct-list 10,25,100
"""
import argparse

from pyspark.sql import functions as F

from common import get_spark, measure, pq, set_parquet_root
from evaluation import CUTOFF, evaluate, sample_users

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct-list", default="10")
ap.add_argument("--window-days", type=int, default=62)
ap.add_argument("--parquet-root", default=None)
args = ap.parse_args()
set_parquet_root(args.parquet_root)

spark = get_spark("cold_start")
raw = (spark.read.parquet(pq(args.name)).select("user_id", "book_id", "date_added")
            .filter(F.col("date_added").isNotNull()))
for pct in [int(x) for x in args.pct_list.split(",")]:
    with measure("cold_start_popularity", dataset=args.name, pct=pct, window_days=args.window_days) as m:
        x = sample_users(raw, pct)
        train = x.filter(F.col("date_added") < CUTOFF)
        after = x.filter(F.col("date_added") >= CUTOFF)
        train_users = train.select("user_id").distinct()
        cold_users = after.select("user_id").distinct().join(train_users, "user_id", "left_anti").cache()
        targets = (after.join(cold_users, "user_id", "left_semi")
                        .join(train.select("book_id").distinct(), "book_id", "left_semi")
                        .select("user_id", "book_id").distinct().cache())
        users = targets.select("user_id").distinct().cache()
        m["cold_users_any_addition"] = cold_users.count()
        m["targets"] = targets.count()
        top = (train.filter(F.col("date_added") >= F.date_sub(F.lit(CUTOFF), args.window_days))
                    .groupBy("book_id").agg(F.count("*").alias("score"))
                    .orderBy(F.col("score").desc(), F.col("book_id")).limit(10).collect())
        # no earlier shelf to filter, so every cold-start user gets the same 10 books
        top10 = spark.createDataFrame([(r.book_id, i + 1) for i, r in enumerate(top)], "book_id int, rank int")
        recs = users.crossJoin(F.broadcast(top10))
        m.update(evaluate(recs, targets))
        cold_users.unpersist()
        targets.unpersist()
        users.unpersist()
spark.stop()
