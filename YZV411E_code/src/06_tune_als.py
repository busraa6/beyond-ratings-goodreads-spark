"""Step 6: first ALS tuning on a validation period (no test data is used).

The training part of the split (before 2017-09-01) is split again in time:
  validation-train: added before --val-start (default 2017-07-01)
  validation-test : added on/after --val-start, same rules as the real test set
                    (book seen in validation-train, not shelved before, user has history)
Each alpha value is trained on validation-train and scored with exact top-K.

Usage: python src/06_tune_als.py [--pct 10] [--alphas 1,10,40] [--rank 32] [--reg 0.1]
"""
import argparse

from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import get_spark, measure, pq
from evaluation import evaluate, load_split, top_k_excluding_seen

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--val-start", default="2017-07-01")
ap.add_argument("--alphas", default="1,10,40")
ap.add_argument("--rank", type=int, default=32)
ap.add_argument("--reg", type=float, default=0.1)
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--blocks", type=int, default=10)
args = ap.parse_args()

spark = get_spark("tune_als")
spark.sparkContext.setCheckpointDir(pq("_checkpoints"))
train, _ = load_split(spark, args.name, args.pct)  # the real test set is not loaded/used

vtrain = train.filter(F.col("date_added") < args.val_start).select("user_id", "book_id").cache()
later = train.filter(F.col("date_added") >= args.val_start)
vtest = (later.join(vtrain.select("book_id").distinct(), "book_id", "left_semi")
              .join(vtrain, ["user_id", "book_id"], "left_anti")
              .join(vtrain.select("user_id").distinct(), "user_id", "left_semi")
              .select("user_id", "book_id").distinct().cache())
users = vtest.select("user_id").distinct().cache()
print("validation rows:", vtrain.count(), "targets:", vtest.count(), "users:", users.count(), flush=True)

data = vtrain.withColumn("conf", F.lit(1.0))
for alpha in [float(a) for a in args.alphas.split(",")]:
    cfg = dict(dataset=args.name, pct=args.pct, val_start=args.val_start, rank=args.rank, reg=args.reg,
               alpha=alpha, iters=args.iters, blocks=args.blocks)
    with measure("als_tune", **cfg) as m:
        model = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True,
                    rank=args.rank, regParam=args.reg, alpha=alpha, maxIter=args.iters,
                    numUserBlocks=args.blocks, numItemBlocks=args.blocks, checkpointInterval=5,
                    coldStartStrategy="drop", seed=42).fit(data)
        scored = (model.recommendForUserSubset(users, 200)
                       .select("user_id", F.explode("recommendations").alias("r"))
                       .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score")))
        m.update(evaluate(top_k_excluding_seen(scored, vtrain), vtest))

# Popularity on the same validation period, for reference.
with measure("popularity_tune", dataset=args.name, pct=args.pct, val_start=args.val_start) as m:
    recent = vtrain.join(train.select("user_id", "book_id", "date_added"), ["user_id", "book_id"]) \
                   .filter(F.col("date_added") >= F.date_sub(F.lit(args.val_start), 62))
    top = recent.groupBy("book_id").agg(F.count("*").alias("score")).orderBy(F.col("score").desc()).limit(200)
    m.update(evaluate(top_k_excluding_seen(users.crossJoin(F.broadcast(top)), vtrain), vtest))
spark.stop()
