"""Step 14: RP3beta graph recommender (graph.py) on any sample, tuned on validation, timed like the ALS methods.

--mode validation: grid alpha x beta, then a coordinate search over the --search settings (each tried with the
    others at their best so far), all on the validation period (training rows before --val-start, targets until
    the cutoff; the test set is not read). Picked by MAP@10.
--mode test --from-validation: the best validation setting (from the graph_eval lines of the metrics file, sample
    --val-pct) is run once on the test set, with every stage timed separately so it can be compared with ALS
    training + scoring: popularity list, recent history (Spark), user inputs (Spark), graph build (driver),
    scoring + shelf filter (workers), evaluation.

With --start popular --decay 0 this is Gonca's pilot model (13_graph_rp3b.py); a synthetic check compares the two.
Usage: python src/14_graph.py --pct 10 --mode validation
       python src/14_graph.py --pct 100 --mode test --from-validation
"""
import argparse
import itertools
import json
import os
import time

from pyspark.sql import functions as F

from common import RESULTS, get_spark, log_metric, measure, set_parquet_root
from evaluation import CUTOFF, evaluate, load_split
import graph

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--mode", choices=["validation", "test"], default="validation")
ap.add_argument("--val-start", default="2017-07-01")
ap.add_argument("--alphas", default="0.5,0.75,1")
ap.add_argument("--betas", default="0.4,0.6,0.8,1")
ap.add_argument("--history", type=int, default=200)
ap.add_argument("--neighbours", type=int, default=100)
ap.add_argument("--catalog-size", type=int, default=20000)
ap.add_argument("--decay", type=float, default=0.0, help="recency half-life in books (0 = all recent books equal)")
ap.add_argument("--start", choices=["popular", "all"], default="popular")
ap.add_argument("--search", default="neighbours=50,200;history=50,100,400;decay=10,30,100;catalog_size=50000;start=all",
                help="coordinate search after the alpha x beta grid (validation only); '' = none")
ap.add_argument("--from-validation", action="store_true")
ap.add_argument("--val-pct", type=int, default=10)
ap.add_argument("--window-days", type=int, default=62)
ap.add_argument("--parquet-root", default=None)
ap.add_argument("--workers", type=int, default=0)
args = ap.parse_args()
set_parquet_root(args.parquet_root)
KEYS = ("alpha", "beta", "history", "neighbours", "catalog_size", "decay", "start")


def best_validation():
    path = RESULTS / os.environ.get("METRICS_FILE", "metrics.jsonl")
    best = None
    for line in path.read_text().splitlines() if path.exists() else []:
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if (r.get("experiment") == "graph_eval" and r.get("mode") == "validation" and r.get("dataset") == args.name
                and r.get("pct") == args.val_pct and (best is None or r["map@10"] > best["map@10"])):
            best = r
    if best is None:
        raise SystemExit("no validation graph_eval lines: run --mode validation first")
    print("graph setting from validation:", {k: best[k] for k in KEYS}, "MAP@10", best["map@10"], flush=True)
    return {k: best[k] for k in KEYS}


spark = get_spark("graph")
train, test = load_split(spark, args.name, args.pct)
base = dict(dataset=args.name, pct=args.pct, mode=args.mode, window_days=args.window_days, workers=args.workers)
if args.mode == "validation":
    cutoff = args.val_start
    base["val_start"] = cutoff
    seen = train.filter(F.col("date_added") < cutoff).select("user_id", "book_id").cache()
    later = train.filter(F.col("date_added") >= cutoff)
    targets = (later.join(seen.select("book_id").distinct(), "book_id", "left_semi")
                    .join(seen, ["user_id", "book_id"], "left_anti")
                    .join(seen.select("user_id").distinct(), "user_id", "left_semi")
                    .select("user_id", "book_id").distinct())
else:
    cutoff = CUTOFF
    seen = train.select("user_id", "book_id")
    targets = test.select("user_id", "book_id")
targets = targets.cache()
users = targets.select("user_id").distinct().cache()
base["users_scored"] = users.count()

hist_cache, input_cache, pop_cache = {}, {}, {}


def run(cfg):
    """One setting: build (reusing cached Spark inputs), score, evaluate. Returns the metric line."""
    with measure("graph_eval", **base, **cfg) as m:
        t = time.perf_counter()
        if cfg["catalog_size"] not in pop_cache:
            pop_cache[cfg["catalog_size"]] = graph.popular_books(train, cutoff, 2 * cfg["catalog_size"],
                                                                 args.window_days)
        ranked = pop_cache[cfg["catalog_size"]]
        m["popular_seconds"] = round(time.perf_counter() - t, 2)
        t = time.perf_counter()
        if cfg["history"] not in hist_cache:
            h = graph.recent_history(train, cutoff, cfg["history"]).cache()
            h.count()
            hist_cache[cfg["history"]] = h
            u = graph.user_inputs(h, seen, users).cache()
            u.count()
            input_cache[cfg["history"]] = u
        m["history_seconds"] = round(time.perf_counter() - t, 2)
        t = time.perf_counter()
        model = graph.build_similarity(spark, hist_cache[cfg["history"]], ranked[:cfg["catalog_size"]],
                                       cfg["alpha"], cfg["beta"], cfg["neighbours"], cfg["start"])
        m["build_seconds"] = round(time.perf_counter() - t, 2)
        m.update(model["stats"])
        t = time.perf_counter()
        recs, bc, fb = graph.recommend(spark, model, input_cache[cfg["history"]], cfg["alpha"], cfg["decay"],
                                       fallback=ranked)
        recs = recs.cache()
        m["rec_rows"] = recs.count()
        m["score_seconds"] = round(time.perf_counter() - t, 2)
        m["fallback_users"] = fb()
        t = time.perf_counter()
        m.update(evaluate(recs, targets))
        m["eval_seconds"] = round(time.perf_counter() - t, 2)
        m["distinct_books@10"] = recs.select("book_id").distinct().count()
        out = dict(m)
    recs.unpersist()
    bc.destroy()
    print(f"  {cfg} -> R {out['recall@10']} MAP {out['map@10']}", flush=True)
    return out


default = dict(alpha=None, beta=None, history=args.history, neighbours=args.neighbours,
               catalog_size=args.catalog_size, decay=args.decay, start=args.start)
if args.mode == "test":
    if args.from_validation:
        cfg = best_validation()
    else:
        cfg = dict(default, alpha=float(args.alphas.split(",")[0]), beta=float(args.betas.split(",")[0]))
    run(cfg)
else:
    best, best_map = None, -1.0
    for a, b in itertools.product([float(x) for x in args.alphas.split(",")], [float(x) for x in args.betas.split(",")]):
        cfg = dict(default, alpha=a, beta=b)
        r = run(cfg)
        if r["map@10"] > best_map:
            best, best_map = cfg, r["map@10"]
    for part in [p for p in args.search.split(";") if p.strip()]:
        key, vals = part.split("=")
        key = key.strip()
        for v in vals.split(","):
            v = v.strip()
            val = v if key == "start" else (float(v) if key in ("alpha", "beta", "decay") else int(v))
            if val == best[key]:
                continue
            cfg = dict(best, **{key: val})
            r = run(cfg)
            if r["map@10"] > best_map:
                best, best_map = cfg, r["map@10"]
        # drop cached inputs of history lengths that lost, to keep memory flat
        for hkey in [x for x in hist_cache if x != best["history"]]:
            hist_cache.pop(hkey).unpersist()
            input_cache.pop(hkey).unpersist()
    log_metric("graph_best", **base, **best, **{"map@10": best_map})
    print("best validation setting:", best, "MAP@10", best_map, flush=True)
spark.stop()
