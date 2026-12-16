"""Step 16: how much of the graph's gain is "the next book of a series the user reads"? (NEXT_STEPS.md 7 + 16)

The graph examples (results/examples_interactions_p100_test.md) are mostly next volumes of series on the shelf.
This script measures that and tests a plain series rule, on the same users and targets as 14_graph.py:

1. targets: share of the period's additions that continue a series on the user's shelf (same series id, not an
   edition of a book already on the shelf);
2. methods: popularity, the graph (best validation setting), a series rule, and the graph without its series
   books (series recommendations removed, the rest moved up): recall, MAP, distinct books, and which share of
   the recommendations and of the hits are series continuations;
3. graph + series rule: weighted reciprocal-rank fusion, lambda picked on validation (as 11_analysis.py);
4. test mode: paired significance tests (bootstrap + t-test, as 11_analysis.py).

Series rule: for each of the user's last --series-history books (latest first), the other books of its series
(series with 2 to --max-series-size works), ranked by how recently the user read the series, then by how many
users have the book; one edition per work; editions of works on the shelf are skipped. Filled up with popularity.

Needs the book -> series map from src/series_map.py (book_series.csv.gz, next to this script on Kaggle).
Usage: python src/15_series.py --pct 10 --mode validation
       python src/15_series.py --pct 100 --mode test --lambda-from-validation
"""
import argparse
import json
import math
import os
import time
from pathlib import Path

import numpy as np
from pyspark.sql import Window, functions as F

from common import RESULTS, get_spark, log_metric, measure, set_parquet_root
from evaluation import CUTOFF, evaluate, load_split, per_user_metrics, top_k_excluding_seen
import graph

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--mode", choices=["validation", "test"], default="validation")
ap.add_argument("--val-start", default="2017-07-01")
ap.add_argument("--val-pct", type=int, default=10)
ap.add_argument("--series-file", default=None,
                help="default: book_series.csv.gz next to this script, or book_series.csv (Kaggle unpacks .gz files)")
ap.add_argument("--graph-config", default=None,
                help="JSON graph setting (alpha, beta, history, neighbours, catalog_size, decay, start) instead of "
                     "the best validation graph_eval line in the metrics file")
ap.add_argument("--series-history", type=int, default=50)
ap.add_argument("--max-series-size", type=int, default=100)
ap.add_argument("--graph-k", type=int, default=50, help="graph list length (room to drop series books)")
ap.add_argument("--lambdas", default="0,0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8,0.9,1")
ap.add_argument("--lambda-from-validation", action="store_true")
ap.add_argument("--rrf-k", type=int, default=60)
ap.add_argument("--bootstrap", type=int, default=1000)
ap.add_argument("--window-days", type=int, default=62)
ap.add_argument("--parquet-root", default=None)
ap.add_argument("--workers", type=int, default=0)
args = ap.parse_args()
set_parquet_root(args.parquet_root)
METRICS = RESULTS / os.environ.get("METRICS_FILE", "metrics.jsonl")


def best_line(experiment, key="map@10", **match):
    best = None
    for line in METRICS.read_text().splitlines() if METRICS.exists() else []:
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if (r.get("experiment") == experiment and r.get("mode") == "validation" and r.get("dataset") == args.name
                and r.get("pct") == args.val_pct and all(r.get(k) == v for k, v in match.items())
                and (best is None or r[key] > best[key])):
            best = r
    if best is None:
        raise SystemExit(f"no validation {experiment} lines (pct {args.val_pct}) in {METRICS}")
    return best


GKEYS = ("alpha", "beta", "history", "neighbours", "catalog_size", "decay", "start")
if args.graph_config:
    gcfg = json.loads(args.graph_config)
    assert set(gcfg) == set(GKEYS), f"--graph-config needs exactly {GKEYS}"
    print("graph setting given:", gcfg, flush=True)
else:
    g = best_line("graph_eval")
    gcfg = {k: g[k] for k in GKEYS}
    print("graph setting from validation:", gcfg, "MAP@10", g["map@10"], flush=True)
if args.series_file is None:
    here = Path(__file__).resolve().parent
    args.series_file = str(next((p for p in (here / "book_series.csv.gz", here / "book_series.csv") if p.exists()),
                                here / "book_series.csv.gz"))
lambdas = [float(x) for x in args.lambdas.split(",")]
if args.mode == "test" and args.lambda_from_validation:
    lb = best_line("series_mix", series_history=args.series_history, max_series_size=args.max_series_size)
    lambdas = [lb["lambda"]]
    print(f"lambda from validation: {lambdas[0]} (MAP@10 {lb['map@10']})", flush=True)

spark = get_spark("series")
train, test = load_split(spark, args.name, args.pct)
base = dict(dataset=args.name, pct=args.pct, mode=args.mode, window_days=args.window_days, workers=args.workers,
            series_history=args.series_history, max_series_size=args.max_series_size,
            **{f"graph_{k}": v for k, v in gcfg.items()})
if args.mode == "validation":
    cutoff = args.val_start
    base["val_start"] = cutoff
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
base["users_scored"] = users.count()
top10 = lambda r: r.filter(F.col("rank") <= 10)

# ---- series map, restricted to real series (2..max works) ----
with measure("series_setup", **base) as m:
    raw = spark.read.csv(args.series_file, header=True, schema="book_id int, work_id long, series_id long")
    size = raw.groupBy("series_id").agg(F.countDistinct("work_id").alias("works"))
    smap = (raw.join(size.filter((F.col("works") >= 2) & (F.col("works") <= args.max_series_size)), "series_id")
               .select("book_id", "work_id", "series_id").cache())
    m["series_rows"] = smap.count()
    m["series"] = smap.select("series_id").distinct().count()
    m["series_books"] = smap.select("book_id").distinct().count()
    shelf_s = seen.join(smap, "book_id")
    shelf_series = shelf_s.select("user_id", "series_id").distinct().cache()     # series the user has started
    shelf_works = shelf_s.select("user_id", "work_id").distinct().cache()        # works (any edition) on the shelf
    m["user_series"] = shelf_series.count()
    shelf_works.count()


def series_pairs(df):
    """The (user_id, book_id) rows of df that continue a series on the user's shelf (not a work already read)."""
    return (df.select("user_id", "book_id").join(smap, "book_id")
              .join(shelf_series, ["user_id", "series_id"], "left_semi")
              .join(shelf_works, ["user_id", "work_id"], "left_anti")
              .select("user_id", "book_id").distinct())


with measure("series_targets", **base) as m:
    st = series_pairs(targets).cache()
    n_t, n_st = targets.count(), st.count()
    m.update(targets=n_t, series_targets=n_st, series_target_share=round(n_st / n_t, 5),
             users_with_series_target_share=round(st.select("user_id").distinct().count() / base["users_scored"], 5))
print(f"series continuations: {n_st:,} of {n_t:,} targets ({100 * n_st / n_t:.1f}%)", flush=True)

# ---- popularity (the shared fallback) ----
recent = (seen_rows.filter(F.col("date_added") >= F.date_sub(F.lit(cutoff), args.window_days))
                   .groupBy("book_id").agg(F.count("*").alias("c")))
ranked = [r.book_id for r in recent.orderBy(F.col("c").desc(), "book_id").limit(2 * gcfg["catalog_size"]).collect()]
pop_top = spark.createDataFrame([(b, float(len(ranked) - i)) for i, b in enumerate(ranked[:200])], "book_id int, score double")
pop_r = top_k_excluding_seen(users.crossJoin(F.broadcast(pop_top)), seen, k=50).cache()
pop_r.count()

# ---- graph (best validation setting), a longer list so series books can be dropped ----
with measure("series_graph", **base) as m:
    ghist = graph.recent_history(seen_rows, cutoff, gcfg["history"]).cache()
    gmodel = graph.build_similarity(spark, ghist, ranked[:gcfg["catalog_size"]], gcfg["alpha"], gcfg["beta"],
                                    gcfg["neighbours"], gcfg["start"])
    graph_r, gbc, _ = graph.recommend(spark, gmodel, graph.user_inputs(ghist, seen, users), gcfg["alpha"],
                                      gcfg["decay"], fallback=ranked, k=args.graph_k)
    graph_r = graph_r.cache()
    m["graph_rows"] = graph_r.count()
    ghist.unpersist()

# ---- series rule ----
with measure("series_rule", **base) as m:
    t = time.perf_counter()
    hist = graph.recent_history(seen_rows, cutoff, args.series_history).join(users, "user_id", "left_semi")
    started = (hist.join(smap.select("book_id", "series_id"), "book_id")
                   .groupBy("user_id", "series_id").agg(F.min("r").alias("r")))       # 0 = series read last
    readers = seen.groupBy("book_id").agg(F.count("*").alias("readers"))
    cand = (started.join(smap, "series_id")
                   .join(seen, ["user_id", "book_id"], "left_anti")
                   .join(shelf_works, ["user_id", "work_id"], "left_anti")
                   .join(readers, "book_id", "left").fillna(0, ["readers"])
                   .groupBy("user_id", "work_id", "book_id").agg(F.min("r").alias("r"), F.max("readers").alias("n")))
    one_edition = Window.partitionBy("user_id", "work_id").orderBy(F.col("r"), F.col("n").desc(), "book_id")
    by_user = Window.partitionBy("user_id").orderBy(F.col("r"), F.col("n").desc(), "book_id")
    series_only = (cand.withColumn("e", F.row_number().over(one_edition)).filter("e = 1")
                       .withColumn("rank", F.row_number().over(by_user)).filter(F.col("rank") <= 50)
                       .select("user_id", "book_id", "rank").cache())
    m["series_rows"] = series_only.count()
    m["users_with_series_recs"] = series_only.select("user_id").distinct().count()
    m["rule_seconds"] = round(time.perf_counter() - t, 2)
# filled up with popularity: series books first, then the popularity list (no repeats)
fill = (series_only.withColumn("src", F.lit(0))
                   .unionByName(pop_r.withColumn("src", F.lit(1)))
                   .groupBy("user_id", "book_id").agg(F.min(F.struct("src", "rank")).alias("o")))
series_r = (fill.withColumn("rank", F.row_number().over(Window.partitionBy("user_id")
                                                         .orderBy(F.col("o.src"), F.col("o.rank"), "book_id")))
                .filter(F.col("rank") <= 10).select("user_id", "book_id", "rank").cache())
series_r.count()

# the graph without series books: drop them from its list, move the rest up
g_series = series_pairs(graph_r)
graph_noseries = (graph_r.join(g_series, ["user_id", "book_id"], "left_anti")
                         .withColumn("rank", F.row_number().over(Window.partitionBy("user_id").orderBy("rank")))
                         .filter(F.col("rank") <= 10).cache())

per_user = {}


def report(name, recs):
    recs = top10(recs)
    n = recs.count()
    hits = recs.join(targets, ["user_id", "book_id"], "left_semi").cache()
    n_hits = hits.count()
    out = dict(evaluate(recs, targets))
    out["distinct_books@10"] = recs.select("book_id").distinct().count()
    out["rec_rows"] = n
    out["series_rec_share"] = round(series_pairs(recs).count() / n, 5) if n else None
    out["hits"] = n_hits
    out["series_hit_share"] = round(series_pairs(hits).count() / n_hits, 5) if n_hits else None
    hits.unpersist()
    log_metric("series_method", method=name, **base, **out)
    print(f"  {name}: R {out['recall@10']} MAP {out['map@10']} series recs {out['series_rec_share']} "
          f"series hits {out['series_hit_share']}", flush=True)
    if args.mode == "test":
        per_user[name] = per_user_metrics(recs, targets).cache()


for name, recs in (("popularity", pop_r), ("graph", graph_r), ("series_rule", series_r),
                   ("graph_without_series", graph_noseries)):
    report(name, recs)

# ---- graph + series rule (weighted reciprocal-rank fusion; lambda = 0 is the graph alone) ----
k = args.rrf_k
both = (graph_r.withColumnRenamed("rank", "rg")
               .join(series_only.withColumnRenamed("rank", "rs"), ["user_id", "book_id"], "full_outer").cache())
both.count()
for lam in lambdas:
    with measure("series_mix", **base, rrf_k=k) as m:
        s = ((1 - lam) * F.coalesce(1.0 / (k + F.col("rg")), F.lit(0.0))
             + lam * F.coalesce(1.0 / (k + F.col("rs")), F.lit(0.0)))
        w = Window.partitionBy("user_id").orderBy(F.col("s").desc(), F.col("book_id"))
        mix = (both.withColumn("s", s).withColumn("rank", F.row_number().over(w))
                   .filter(F.col("rank") <= 10).select("user_id", "book_id", "rank").cache())
        m["lambda"] = lam
        m.update(evaluate(mix, targets))
        m["distinct_books@10"] = mix.select("book_id").distinct().count()
    print(f"  mix lambda {lam}: R {m['recall@10']} MAP {m['map@10']}", flush=True)
    if args.mode == "test":
        per_user["graph+series"] = per_user_metrics(mix, targets).cache()
    mix.unpersist()


def collect_user_metrics(df):
    rows = sorted(df.select("user_id", "recall", "ap").rdd.map(tuple).collect())
    a = np.asarray(rows, dtype=np.float64)
    return a[:, 0].astype(np.int64), a[:, 1], a[:, 2]


def significance(a_name, b_name):
    """Paired comparison on the same users (as 11_analysis.py): a - b per user, t-test and bootstrap CI."""
    ua, ra, pa = collect_user_metrics(per_user[a_name])
    ub, rb, pb = collect_user_metrics(per_user[b_name])
    assert np.array_equal(ua, ub), "the two methods must be evaluated on the same users"
    rng = np.random.default_rng(42)
    n = len(ua)
    for metric, x, y in (("recall@10", ra, rb), ("map@10", pa, pb)):
        d = x - y
        mean, sd = d.mean(), d.std(ddof=1)
        t = mean / (sd / math.sqrt(n)) if sd > 0 else 0.0
        boots = np.concatenate([d[rng.integers(0, n, size=(min(50, args.bootstrap - s), n))].mean(axis=1)
                                for s in range(0, args.bootstrap, 50)])
        log_metric("series_significance", **base, a=a_name, b=b_name, metric=metric, n=n,
                   mean_a=round(x.mean(), 6), mean_b=round(y.mean(), 6), diff=round(mean, 6),
                   rel_diff_pct=round(100 * mean / y.mean(), 2) if y.mean() else None,
                   ci95_lo=round(float(np.percentile(boots, 2.5)), 6),
                   ci95_hi=round(float(np.percentile(boots, 97.5)), 6),
                   t=round(t, 3), p_value=float(f"{math.erfc(abs(t) / math.sqrt(2)):.3g}"),
                   a_better=int((d > 0).sum()), b_better=int((d < 0).sum()), ties=int((d == 0).sum()),
                   bootstrap=args.bootstrap)


if args.mode == "test":
    significance("series_rule", "popularity")
    significance("graph", "series_rule")
    significance("graph_without_series", "popularity")
    if lambdas[0] != 0:
        significance("graph+series", "graph")
gbc.destroy()
spark.stop()
