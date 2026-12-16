"""Step 10: faster top-K scoring for ALS, compared on the same trained model.

Why: on the full data, ALS training takes ~8 min on 7 workers but exact scoring takes ~85 min. The tuning grid
on Kaggle showed that scoring time hardly depends on the rank (rank 16 -> 64: +20%), so the time goes into
Spark's join/shuffle/sort machinery of recommendForUserSubset, not into arithmetic.

Methods (--methods, comma list):
  spark      Spark's built-in exact scoring: recommendForUserSubset (block cross join + per-block top-K).
  broadcast  Exact scoring without shuffle: the book factors (#books x rank floats, e.g. 1.4M x 32 = 180 MB)
             are broadcast once to every worker; each worker scores its users with numpy matrix products
             (BLAS) and keeps the top candidates with argpartition.
  bounded    Exact like broadcast, but mostly as cheap as popular: the popular N books are scored for everyone,
             and rare books only for users where the bound |user| |book| says one could still enter their top 10
             unseen books (topk.bounded_top_unseen). The shelf filter runs inside the worker. Reports how many
             users needed rare books and how many rare books were scored.
  popular    Like broadcast, but only over the N books added most often in the --window-days before the
             cutoff (--catalog-sizes, e.g. 20000,50000). On the 10% split the top 50k recent books
             (3.6% of the catalog) contain 62% of all test books.

Every method returns --candidates (200) books per user; then the same step as 05_als.py removes books already
on the shelf and keeps the top 10. Reported per method: score_seconds (candidate generation only),
seconds (+ shelf filter + evaluation), peak RAM, Recall@10, MAP@10 and, if spark is run first,
overlap@10 with Spark's exact top-10 (broadcast should give ~1.0: same scores, different engine).

On a cluster the numpy work runs in Python worker processes outside the executor JVM heap: give them room,
e.g. --properties spark.executor.memoryOverhead=2g (and a smaller --batch-mb if a worker is killed).

Usage: python src/10_fast_scoring.py --pct 10 --rank 64 --alpha 1 [--methods spark,broadcast,popular]
"""
import argparse
import time

from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import executor_peak_memory, get_spark, measure, pq, set_parquet_root
from evaluation import CUTOFF, evaluate, load_split, top_k_excluding_seen
from topk import bounded_top_unseen, broadcast_topk

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--rank", type=int, default=64)
ap.add_argument("--reg", type=float, default=0.1)
ap.add_argument("--alpha", type=float, default=1.0)
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--blocks", type=int, default=10)
ap.add_argument("--weights", default="0,0,0", help="w_read,w_rating,w_review (0,0,0 = plain ALS)")
ap.add_argument("--methods", default="spark,broadcast,popular")
ap.add_argument("--catalog-sizes", default="20000,50000,100000", help="book counts for the popular method")
ap.add_argument("--window-days", type=int, default=62, help="popularity window before the cutoff")
ap.add_argument("--candidates", type=int, default=200)
ap.add_argument("--batch-mb", type=int, default=256, help="max size of one users x books score matrix (MB)")
ap.add_argument("--max-users", type=int, default=0, help="score only this many eval users (0 = all)")
ap.add_argument("--parquet-root", default=None, help="e.g. gs://bucket/parquet on Dataproc")
ap.add_argument("--workers", type=int, default=0, help="cluster workers, recorded in metrics (0 = local)")
ap.add_argument("--repeat", type=int, default=0, help="repeat index, recorded in metrics")
ap.add_argument("--tag", default=None, help="campaign name recorded in metrics, e.g. curve or repeats")
args = ap.parse_args()
set_parquet_root(args.parquet_root)
w = [float(x) for x in args.weights.split(",")]
assert len(w) == 3, "--weights needs w_read,w_rating,w_review"

spark = get_spark("fast_scoring")
sc = spark.sparkContext
on_gcs = (args.parquet_root or "").startswith("gs://")
sc.setCheckpointDir("hdfs:///tmp/als_checkpoints" if on_gcs else pq("_checkpoints"))
train, test = load_split(spark, args.name, args.pct)

users = test.select("user_id").distinct()
if args.max_users:
    users = users.orderBy(F.xxhash64("user_id")).limit(args.max_users)
users = users.cache()
test = test.join(users, "user_id", "left_semi").cache()
n_users = users.count()

base = dict(dataset=args.name, pct=args.pct, rank=args.rank, reg=args.reg, alpha=args.alpha, iters=args.iters,
            blocks=args.blocks, weighted=any(w), w_read=w[0], w_rating=w[1], w_review=w[2], workers=args.workers,
            repeat=args.repeat, candidates=args.candidates, eval_users_scored=n_users,
            shuffle_partitions=int(spark.conf.get("spark.sql.shuffle.partitions")))
if args.tag:
    base["tag"] = args.tag

# ---- ALS model, trained once and shared by all methods ----
if any(w):
    known = F.col("date_updated") < F.lit(CUTOFF)
    sig = lambda c: F.when(known & c, 1.0).otherwise(0.0)
    conf = 1 + w[0] * sig(F.col("is_read")) + w[1] * sig(F.col("rating") >= 4) + w[2] * sig(F.col("is_reviewed"))
else:
    conf = F.lit(1.0)
with measure("fast_als_train", **base) as m:
    model = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True,
                rank=args.rank, regParam=args.reg, alpha=args.alpha, maxIter=args.iters,
                numUserBlocks=args.blocks, numItemBlocks=args.blocks, checkpointInterval=5,
                coldStartStrategy="drop", seed=42).fit(train.select("user_id", "book_id", conf.alias("conf")))
    user_f = (model.userFactors.join(users, F.col("id") == F.col("user_id"))
                   .select("user_id", F.col("features").alias("f")).cache())
    m["users_with_factors"] = user_f.count()
    m["books"] = model.itemFactors.count()

parts = max(sc.defaultParallelism * 2, 8)
user_f = user_f.repartition(parts).cache()
user_f.count()


def broadcast_scores(book_ids):
    """Top-`candidates` books per user by exact inner product, over the books in `book_ids` (None = all)."""
    items = model.itemFactors
    if book_ids is not None:
        items = items.join(book_ids.withColumnRenamed("book_id", "id"), "id")
    return broadcast_topk(spark, items, user_f, args.candidates, args.batch_mb)


def bounded_recs(book_ids):
    """Exact top 10 unseen books over all books: popular books first, rare books only where the norm bound
    allows. The shelves travel with the users, so the shelf filter happens in the worker (no join with train)."""
    shelf = train.groupBy("user_id").agg(F.collect_list("book_id").alias("shelf"))
    users_s = user_f.join(shelf, "user_id", "left")
    return bounded_top_unseen(spark, model.itemFactors, book_ids, users_s, 10, args.batch_mb)


def spark_scores():
    return (model.recommendForUserSubset(users, args.candidates)
                 .select("user_id", F.explode("recommendations").alias("r"))
                 .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score")))


def run(method, make, keep=False, filtered=False, **extra):
    """Times candidate generation (score_seconds) and the full method incl. shelf filter and evaluation."""
    global exact_top
    cfg = dict(base, method=method, **extra)
    print(f"--- {method} {extra}", flush=True)
    with measure("fast_scoring", **cfg) as m:
        t0 = time.perf_counter()
        made = make()
        cand, bc, n_books = made[:3]
        cand = cand.cache()
        m["candidate_rows"] = cand.count()
        m["score_seconds"] = round(time.perf_counter() - t0, 2)
        m["books_scored"] = n_books
        if len(made) > 3:
            m.update(made[3]())
        # filtered: make() already returned the top 10 unseen books (user_id, book_id, rank)
        recs = cand if filtered else top_k_excluding_seen(cand, train).cache()
        m.update(evaluate(recs, test))
        m["distinct_books@10"] = recs.select("book_id").distinct().count()   # catalog coverage
        if exact_top is not None:
            m["overlap@10"] = round(recs.join(exact_top, ["user_id", "book_id"]).count() / max(exact_top.count(), 1), 4)
        if args.workers:
            m["_post"] = lambda: executor_peak_memory(spark)
    if not filtered:
        cand.unpersist()
    if bc is not None:
        if keep:   # recs stays cached and its plan still refers to the broadcast: destroy it at the end
            kept.append(bc)
        else:
            bc.destroy()
    return recs


exact_top = None
kept = []
methods = [x.strip() for x in args.methods.split(",") if x.strip()]
for method in methods:
    if method == "spark":
        exact_top = run("spark", lambda: (spark_scores(), None, None))
    elif method == "broadcast":
        recs = run("broadcast", lambda: broadcast_scores(None), keep=exact_top is None)
        if exact_top is None:
            exact_top = recs          # exact top 10: later methods report their overlap with it
        else:
            recs.unpersist()
    elif method == "popular":
        recent = (train.filter(F.col("date_added") >= F.date_sub(F.lit(CUTOFF), args.window_days))
                       .groupBy("book_id").agg(F.count("*").alias("c")).cache())
        for n in [int(x) for x in args.catalog_sizes.split(",")]:
            top_n = recent.orderBy(F.col("c").desc(), F.col("book_id")).limit(n).select("book_id")
            run("popular", lambda: broadcast_scores(top_n), catalog_size=n, window_days=args.window_days).unpersist()
    elif method == "bounded":
        recent = (train.filter(F.col("date_added") >= F.date_sub(F.lit(CUTOFF), args.window_days))
                       .groupBy("book_id").agg(F.count("*").alias("c")).cache())
        for n in [int(x) for x in args.catalog_sizes.split(",")]:
            top_n = recent.orderBy(F.col("c").desc(), F.col("book_id")).limit(n).select("book_id")
            run("bounded", lambda: bounded_recs(top_n), filtered=True, catalog_size=n,
                window_days=args.window_days).unpersist()
    else:
        raise SystemExit(f"unknown method {method}")
for b in kept:
    b.destroy()
spark.stop()
