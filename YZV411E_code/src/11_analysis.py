"""Step 11: is ALS really different from popularity, why do popular candidates lose nothing, and does a mix help?

One ALS model (plain implicit ALS, seed 42) and the popularity list, compared on the same users:

1. Significance (experiment an_significance): per-user Recall@10 and AP@10 of two methods are paired (same user),
   so the test is on the per-user differences: mean difference, a 95% bootstrap interval (resampling users),
   a paired t-test (normal approximation; there are 28k-291k users) and how many users each method wins.
2. Coverage (an_coverage): for the N books added most in the --window-days before the cutoff, the share of
   ALS's top 10, of ALS's 200 candidates, and of the test books that lie in that list. This explains why scoring
   only the popular 20k books (10_fast_scoring.py) gives the same Recall/MAP as scoring all books.
3. Mix (an_mix): weighted reciprocal-rank fusion of the two ranked lists (both after the shelf filter),
     score = (1 - lambda) / (k + rank_ALS) + lambda / (k + rank_popularity),   k = 60, missing rank -> 0.
   lambda = 0 is ALS, lambda = 1 is popularity. --mode validation tries the --lambdas grid on the validation
   period (training data before --val-start, targets until the cutoff; the test set is not read). --mode test with
   --lambda-from-validation reads the best lambda (by MAP@10) from the validation lines in the metrics file and
   evaluates only that one on the test set, so the test set is used once.

ALS candidates come from exact broadcast scoring over all books (topk.py).

Usage: python src/11_analysis.py --pct 10 --mode validation
       python src/11_analysis.py --pct 100 --mode test --lambda-from-validation
"""
import argparse
import json
import math
import os

import numpy as np
from pyspark.ml.recommendation import ALS
from pyspark.sql import Window, functions as F

from common import RESULTS, get_spark, log_metric, measure, pq, set_parquet_root
from evaluation import CUTOFF, evaluate, load_split, per_user_metrics, top_k_excluding_seen
from topk import broadcast_topk

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--mode", choices=["validation", "test"], default="validation")
ap.add_argument("--val-start", default="2017-07-01")
ap.add_argument("--rank", type=int, default=32)
ap.add_argument("--reg", type=float, default=0.1)
ap.add_argument("--alpha", type=float, default=10.0)
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--blocks", type=int, default=10)
ap.add_argument("--candidates", type=int, default=200)
ap.add_argument("--window-days", type=int, default=62)
ap.add_argument("--coverage-sizes", default="1000,2000,5000,10000,20000,50000,100000")
ap.add_argument("--lambdas", default="0,0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8,0.9,1")
ap.add_argument("--rrf-k", type=int, default=60)
ap.add_argument("--lambda-from-validation", action="store_true",
                help="test mode: use the lambda with the best validation MAP@10 from the metrics file")
ap.add_argument("--val-pct", type=int, default=10, help="sample whose validation lines pick lambda")
ap.add_argument("--bootstrap", type=int, default=1000)
ap.add_argument("--batch-mb", type=int, default=256)
ap.add_argument("--parquet-root", default=None)
ap.add_argument("--workers", type=int, default=0)
args = ap.parse_args()
set_parquet_root(args.parquet_root)

base = dict(dataset=args.name, pct=args.pct, mode=args.mode, rank=args.rank, reg=args.reg, alpha=args.alpha,
            iters=args.iters, blocks=args.blocks, window_days=args.window_days, workers=args.workers)
if args.mode == "validation":
    base["val_start"] = args.val_start


def best_validation_lambda():
    path = RESULTS / os.environ.get("METRICS_FILE", "metrics.jsonl")
    best = None
    for line in path.read_text().splitlines() if path.exists() else []:
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if (r.get("experiment") == "an_mix" and r.get("mode") == "validation" and r.get("dataset") == args.name
                and r.get("pct") == args.val_pct and r.get("rank") == args.rank and r.get("alpha") == args.alpha
                and r.get("rrf_k") == args.rrf_k and (best is None or r["map@10"] > best["map@10"])):
            best = r
    if best is None:
        raise SystemExit("no validation an_mix lines found: run --mode validation first")
    print(f"lambda from validation (pct {args.val_pct}): {best['lambda']} (MAP@10 {best['map@10']})", flush=True)
    return best["lambda"]


lambdas = [float(x) for x in args.lambdas.split(",")]
if args.mode == "test" and args.lambda_from_validation:
    lambdas = [best_validation_lambda()]

spark = get_spark("analysis")
sc = spark.sparkContext
on_gcs = (args.parquet_root or "").startswith("gs://")
sc.setCheckpointDir("hdfs:///tmp/als_checkpoints" if on_gcs else pq("_checkpoints"))

# ---- data: the real split, or the validation period inside its training data ----
train, test = load_split(spark, args.name, args.pct)
if args.mode == "validation":
    cutoff = args.val_start
    seen_rows = train.filter(F.col("date_added") < cutoff)
    seen = seen_rows.select("user_id", "book_id").cache()
    later = train.filter(F.col("date_added") >= cutoff)
    targets = (later.join(seen.select("book_id").distinct(), "book_id", "left_semi")
                    .join(seen, ["user_id", "book_id"], "left_anti")
                    .join(seen.select("user_id").distinct(), "user_id", "left_semi")
                    .select("user_id", "book_id").distinct())
else:
    cutoff = CUTOFF
    seen_rows = train
    seen = train.select("user_id", "book_id").cache()
    targets = test.select("user_id", "book_id")
targets = targets.cache()
users = targets.select("user_id").distinct().cache()
n_users = users.count()
print(f"mode={args.mode} pct={args.pct} users={n_users} targets={targets.count()}", flush=True)
base["users_scored"] = n_users

# ---- ALS and its 200 candidates (exact, all books) ----
with measure("an_als_train", **base) as m:
    model = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True,
                rank=args.rank, regParam=args.reg, alpha=args.alpha, maxIter=args.iters,
                numUserBlocks=args.blocks, numItemBlocks=args.blocks, checkpointInterval=5,
                coldStartStrategy="drop", seed=42).fit(seen.select("user_id", "book_id", F.lit(1.0).alias("conf")))
    user_f = (model.userFactors.join(users, F.col("id") == F.col("user_id"))
                   .select("user_id", F.col("features").alias("f"))
                   .repartition(max(sc.defaultParallelism * 2, 8)).cache())
    m["users_with_factors"] = user_f.count()
    m["books"] = n_books = model.itemFactors.count()

with measure("an_candidates", **base) as m:
    cand, bc, _ = broadcast_topk(spark, model.itemFactors, user_f, args.candidates, args.batch_mb)
    # rank among the books not yet on the shelf, 1..candidates (ties: smaller book_id first, as in evaluation.py)
    als_r = top_k_excluding_seen(cand, seen, k=args.candidates).cache()
    m["als_rows"] = als_r.count()   # bc stays alive: the cached plan of als_r still refers to it
    recent = (seen_rows.filter(F.col("date_added") >= F.date_sub(F.lit(cutoff), args.window_days))
                       .groupBy("book_id").agg(F.count("*").alias("c")).cache())
    pop_top = recent.orderBy(F.col("c").desc(), F.col("book_id")).limit(args.candidates)
    pop_r = top_k_excluding_seen(users.crossJoin(F.broadcast(pop_top.withColumnRenamed("c", "score"))),
                                 seen, k=args.candidates).cache()
    m["pop_rows"] = pop_r.count()

top10 = lambda r: r.filter(F.col("rank") <= 10)
per_user = {"als": per_user_metrics(top10(als_r), targets).cache(),
            "popularity": per_user_metrics(top10(pop_r), targets).cache()}
for name in per_user:
    rec = (top10(als_r) if name == "als" else top10(pop_r))
    log_metric("an_method", method=name, **base, **evaluate(rec, targets))


def collect_user_metrics(df):
    """Per-user metrics to numpy, sorted by user_id (RDD collect: no Arrow, see topk.py)."""
    rows = sorted(df.select("user_id", "recall", "ap").rdd.map(tuple).collect())
    a = np.asarray(rows, dtype=np.float64)
    return a[:, 0].astype(np.int64), a[:, 1], a[:, 2]


def significance(a_name, b_name):
    """Paired comparison of two methods on the same users: a - b per user."""
    ua, ra, pa = collect_user_metrics(per_user[a_name])
    ub, rb, pb = collect_user_metrics(per_user[b_name])
    assert np.array_equal(ua, ub), "the two methods must be evaluated on the same users"
    rng = np.random.default_rng(42)
    n = len(ua)
    for metric, x, y in (("recall@10", ra, rb), ("map@10", pa, pb)):
        d = x - y
        mean, sd = d.mean(), d.std(ddof=1)
        t = mean / (sd / math.sqrt(n)) if sd > 0 else 0.0
        boots = []
        for s in range(0, args.bootstrap, 50):   # 50 resamples at a time keeps memory small
            idx = rng.integers(0, n, size=(min(50, args.bootstrap - s), n))
            boots.append(d[idx].mean(axis=1))
        boots = np.concatenate(boots)
        log_metric("an_significance", **base, a=a_name, b=b_name, metric=metric, n=n,
                   mean_a=round(x.mean(), 6), mean_b=round(y.mean(), 6), diff=round(mean, 6),
                   rel_diff_pct=round(100 * mean / y.mean(), 2) if y.mean() else None,
                   ci95_lo=round(float(np.percentile(boots, 2.5)), 6),
                   ci95_hi=round(float(np.percentile(boots, 97.5)), 6),
                   t=round(t, 3), p_value=float(f"{math.erfc(abs(t) / math.sqrt(2)):.3g}"),
                   a_better=int((d > 0).sum()), b_better=int((d < 0).sum()), ties=int((d == 0).sum()),
                   bootstrap=args.bootstrap)


significance("als", "popularity")

# ---- coverage of the popular list ----
with measure("an_coverage_all", **base) as m:
    ranked = recent.select("book_id", F.row_number().over(Window.orderBy(F.col("c").desc(), F.col("book_id")))
                                      .alias("pop_rank")).cache()
    m["recent_books"] = ranked.count()
    sizes = [int(x) for x in args.coverage_sizes.split(",")]

    def shares(df):
        big = F.coalesce(F.col("pop_rank"), F.lit(1 << 30))
        row = (df.select("book_id").join(ranked, "book_id", "left")
                 .agg(*[F.avg((big <= n).cast("double")).alias(f"n{n}") for n in sizes]).first())
        return {n: row[f"n{n}"] for n in sizes}

    s10, s200, st = shares(top10(als_r)), shares(als_r), shares(targets)
    for n in sizes:
        log_metric("an_coverage", **base, catalog_size=n, catalog_share=round(n / n_books, 5),
                   als_top10_in=round(s10[n], 5), als_top200_in=round(s200[n], 5), test_in=round(st[n], 5),
                   books=n_books)

# ---- ALS + popularity mix (weighted reciprocal-rank fusion) ----
k = args.rrf_k
both = (als_r.withColumnRenamed("rank", "ra")
             .join(pop_r.withColumnRenamed("rank", "rp"), ["user_id", "book_id"], "full_outer").cache())
print("fusion rows:", both.count(), flush=True)
for lam in lambdas:
    with measure("an_mix", **base, rrf_k=k) as m:
        sc_ = ((1 - lam) * F.coalesce(1.0 / (k + F.col("ra")), F.lit(0.0))
               + lam * F.coalesce(1.0 / (k + F.col("rp")), F.lit(0.0)))
        w = Window.partitionBy("user_id").orderBy(F.col("s").desc(), F.col("book_id"))
        recs = (both.withColumn("s", sc_).withColumn("rank", F.row_number().over(w))
                    .filter(F.col("rank") <= 10).select("user_id", "book_id", "rank").cache())
        m["lambda"] = lam
        m.update(evaluate(recs, targets))
    if args.mode == "test":
        per_user["mix"] = per_user_metrics(recs, targets).cache()
        significance("mix", "popularity")
        significance("mix", "als")
    recs.unpersist()
bc.destroy()
spark.stop()
