"""Step 6: ALS tuning on a validation period (the real test set is never used).

The training part of the split (before 2017-09-01) is split again in time:
  validation-train: added before --val-start (default 2017-07-01)
  validation-test : added on/after --val-start, same rules as the real test set
                    (book seen in validation-train, not shelved before, user has history)

Every combination of --ranks x --alphas x --regs x --weights is trained on validation-train and
scored with exact top-K, so rank and alpha are no longer mixed up (each rank is run with every alpha).

--weights is a ';'-separated list of behavior weights "w_read,w_rating,w_review":
  conf = 1 + w_read*is_read + w_rating*(rating >= 4) + w_review*is_reviewed
"0,0,0" is plain implicit ALS (conf = 1). As in 05_als.py, a signal is only used if it was known
before the validation start (date_updated < --val-start), so validation does not see the future.

--skip-done skips combinations already in the metrics file (useful when a Kaggle/cloud session
stops halfway: rerun the same command and it continues).

Examples:
  python src/06_tune_als.py --pct 10 --ranks 16,32,64 --alphas 1,5,10,40
  python src/06_tune_als.py --pct 10 --ranks 32 --alphas 10 --weights "0,0,0;1,1,1;1,3,3;0,2,4"
"""
import argparse
import itertools
import json
import os
import time

from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import RESULTS, executor_peak_memory, get_spark, measure, pq, set_parquet_root
from evaluation import evaluate, load_split, top_k_excluding_seen


def floats(s):
    return [float(x) for x in s.split(",") if x.strip()]


ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--val-start", default="2017-07-01")
ap.add_argument("--ranks", default="32")
ap.add_argument("--alphas", default="1,10,40")
ap.add_argument("--regs", default="0.1")
ap.add_argument("--weights", default="0,0,0", help='e.g. "0,0,0;1,1,1;1,3,3" (w_read,w_rating,w_review)')
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--blocks", type=int, default=10)
ap.add_argument("--candidates", type=int, default=200)
ap.add_argument("--skip-done", action="store_true", help="skip combinations already in the metrics file")
ap.add_argument("--no-popularity", action="store_true", help="do not score the popularity reference")
ap.add_argument("--parquet-root", default=None, help="e.g. gs://bucket/parquet on Dataproc")
ap.add_argument("--workers", type=int, default=0, help="cluster workers, recorded in metrics (0 = local)")
args = ap.parse_args()
set_parquet_root(args.parquet_root)

ranks = [int(r) for r in floats(args.ranks)]
weight_sets = [tuple(floats(w)) for w in args.weights.split(";") if w.strip()]
assert all(len(w) == 3 for w in weight_sets), "each weight set needs 3 numbers: w_read,w_rating,w_review"
grid = list(itertools.product(ranks, floats(args.alphas), floats(args.regs), weight_sets))


def cfg_of(rank, alpha, reg, w):
    return dict(dataset=args.name, pct=args.pct, val_start=args.val_start, rank=rank, reg=reg, alpha=alpha,
                iters=args.iters, blocks=args.blocks, weighted=any(w), w_read=w[0], w_rating=w[1], w_review=w[2])


def key(c):
    # Older als_tune lines have no weights: they were plain ALS, i.e. weights 0,0,0.
    return tuple(float(c.get(k, 0) or 0) if k not in ("dataset", "val_start") else c.get(k)
                 for k in ("dataset", "pct", "val_start", "rank", "reg", "alpha", "iters", "blocks",
                           "w_read", "w_rating", "w_review"))


done = set()
metrics_file = RESULTS / os.environ.get("METRICS_FILE", "metrics.jsonl")
if args.skip_done and metrics_file.exists():
    for line in metrics_file.read_text().splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if rec.get("experiment") == "als_tune" and "recall@10" in rec:
            done.add(key(rec))
todo = [g for g in grid if key(cfg_of(*g)) not in done]
print(f"grid: {len(grid)} combinations, {len(grid) - len(todo)} already done, {len(todo)} to run", flush=True)

spark = get_spark("tune_als")
on_gcs = (args.parquet_root or "").startswith("gs://")
spark.sparkContext.setCheckpointDir("hdfs:///tmp/als_checkpoints" if on_gcs else pq("_checkpoints"))
train, _ = load_split(spark, args.name, args.pct)  # the real test set is not loaded/used

need_signals = any(any(w) for _, _, _, w in todo)
cols = ["user_id", "book_id"] + (["is_read", "rating", "is_reviewed", "date_updated"] if need_signals else [])
vtrain = train.filter(F.col("date_added") < args.val_start).select(*cols).cache()
seen = vtrain.select("user_id", "book_id")
later = train.filter(F.col("date_added") >= args.val_start)
vtest = (later.join(seen.select("book_id").distinct(), "book_id", "left_semi")
              .join(seen, ["user_id", "book_id"], "left_anti")
              .join(seen.select("user_id").distinct(), "user_id", "left_semi")
              .select("user_id", "book_id").distinct().cache())
users = vtest.select("user_id").distinct().cache()
print("validation rows:", vtrain.count(), "targets:", vtest.count(), "users:", users.count(), flush=True)


def confidence(w):
    if not any(w):
        return F.lit(1.0)
    known = F.col("date_updated") < F.lit(args.val_start)
    sig = lambda c: F.when(known & c, 1.0).otherwise(0.0)
    return (1 + w[0] * sig(F.col("is_read")) + w[1] * sig(F.col("rating") >= 4)
            + w[2] * sig(F.col("is_reviewed")))


def free_als_memory(sc):
    """ALS keeps its final user/item factor RDDs cached; drop them before the next model of the grid."""
    for rdd in sc._jsc.getPersistentRDDs().values():
        name = rdd.name() or ""
        if "Factors" in name or "Blocks" in name:
            rdd.unpersist(False)


for i, (rank, alpha, reg, w) in enumerate(todo, 1):
    cfg = cfg_of(rank, alpha, reg, w)
    print(f"[{i}/{len(todo)}] rank={rank} alpha={alpha} reg={reg} weights={w}", flush=True)
    data = vtrain.select("user_id", "book_id", confidence(w).alias("conf"))
    with measure("als_tune", workers=args.workers, **cfg) as m:
        t0 = time.perf_counter()
        model = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True,
                    rank=rank, regParam=reg, alpha=alpha, maxIter=args.iters,
                    numUserBlocks=args.blocks, numItemBlocks=args.blocks, checkpointInterval=5,
                    coldStartStrategy="drop", seed=42).fit(data)
        m["train_seconds"] = round(time.perf_counter() - t0, 2)
        scored = (model.recommendForUserSubset(users, args.candidates)
                       .select("user_id", F.explode("recommendations").alias("r"))
                       .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score")))
        m.update(evaluate(top_k_excluding_seen(scored, seen), vtest))
        if args.workers:
            m["_post"] = lambda: executor_peak_memory(spark)
    free_als_memory(spark.sparkContext)

# Popularity on the same validation period, for reference.
if not args.no_popularity:
    with measure("popularity_tune", dataset=args.name, pct=args.pct, val_start=args.val_start) as m:
        recent = train.filter((F.col("date_added") < args.val_start)
                              & (F.col("date_added") >= F.date_sub(F.lit(args.val_start), 62)))
        top = (recent.groupBy("book_id").agg(F.count("*").alias("score"))
                     .orderBy(F.col("score").desc(), F.col("book_id")).limit(args.candidates))
        m.update(evaluate(top_k_excluding_seen(users.crossJoin(F.broadcast(top)), seen), vtest))
spark.stop()
