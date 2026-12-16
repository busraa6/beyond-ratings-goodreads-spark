"""Step 16: explain the graph model's recommendations for a few real test users (for the presentation).

Builds the RP3beta graph exactly as 14_graph.py does on the test cutoff (same setting, all users' recent books),
then for a deterministic sample of test users (20-300 shelf books, ordered by xxhash64(user_id)):
  - the user's recent books with their walk weights, the graph's top 10 with scores, the popularity top 10;
  - which of the top 10 the user really added in the test period (hits);
  - for every hit j: how much each recent book i contributed, w_i * S[i, j], so the "path" i -> readers -> j can
    be shown;
  - for the strongest path of each user's first hit: the number of co-readers (users with both i and j among their
    last H books), the readers of i and of j, and a few co-readers with their number of recent books.
Book ids only: report/explain_titles.py adds titles from the Goodreads metadata.

Usage: python src/16_explain.py --pct 100 --graph-config '{"alpha": 0.35, ...}' [--sample 4000 --keep 40]
"""
import argparse
import json
import time

import numpy as np
from pyspark.sql import functions as F

from common import RESULTS, get_spark, log_metric, set_parquet_root
from evaluation import CUTOFF, load_split
import graph

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=100)
ap.add_argument("--graph-config", required=True, help="JSON with alpha, beta, history, neighbours, catalog_size, "
                                                       "decay, start (the setting used on the test set)")
ap.add_argument("--sample", type=int, default=4000, help="test users scored for the examples")
ap.add_argument("--keep", type=int, default=40, help="users with a hit written to the output")
ap.add_argument("--coreaders", type=int, default=6, help="co-readers listed per strongest path")
ap.add_argument("--users", default="", help="comma-separated test users to explain instead of the sample: "
                "every top-10 book gets its paths and co-reader counts (output explain_<name>_p<pct>_selected.json)")
ap.add_argument("--window-days", type=int, default=62)
ap.add_argument("--parquet-root", default=None)
args = ap.parse_args()
set_parquet_root(args.parquet_root)
cfg = json.loads(args.graph_config)
t0 = time.perf_counter()
times = {}

spark = get_spark("explain")
train, test = load_split(spark, args.name, args.pct)
seen = train.select("user_id", "book_id")
targets = test.select("user_id", "book_id").distinct()

t = time.perf_counter()
ranked = graph.popular_books(train, CUTOFF, 2 * cfg["catalog_size"], args.window_days)
times["popular_seconds"] = round(time.perf_counter() - t, 1)
t = time.perf_counter()
hist = graph.recent_history(train, CUTOFF, cfg["history"]).cache()
hist.count()
times["history_seconds"] = round(time.perf_counter() - t, 1)
t = time.perf_counter()
model = graph.build_similarity(spark, hist, ranked[:cfg["catalog_size"]], cfg["alpha"], cfg["beta"],
                               cfg["neighbours"], cfg["start"])
times["build_seconds"] = round(time.perf_counter() - t, 1)
print("graph:", model["stats"], times, flush=True)

# deterministic sample of test users with a mid-sized shelf (as report/examples.py's users)
shelf_n = seen.groupBy("user_id").agg(F.countDistinct("book_id").alias("shelf_n"))
chosen = [int(x) for x in args.users.split(",") if x.strip()]
if chosen:
    users = spark.createDataFrame([(u,) for u in chosen], "user_id int").cache()
else:
    users = (targets.select("user_id").distinct().join(shelf_n, "user_id")
                    .filter((F.col("shelf_n") >= 20) & (F.col("shelf_n") <= 300))
                    .orderBy(F.xxhash64("user_id"), "user_id").limit(args.sample).select("user_id").cache())
inputs = graph.user_inputs(hist, seen, users).cache()
rows = {r.user_id: r for r in inputs.collect()}
tg = {}
for r in targets.join(users, "user_id", "left_semi").collect():
    tg.setdefault(r.user_id, set()).add(r.book_id)

S_rows, src_ids, cat_ids = model["S"], model["src_ids"], model["cat_ids"]
alpha, decay = cfg["alpha"], cfg["decay"]


def paths_of(sub, c, w, books_ok, r_ok, score, n=5):
    col = sub[:, [c]].toarray().ravel()
    contrib = w * col
    idx = np.argsort(-contrib)[:n]
    return [dict(source=int(books_ok[i]), recency=int(r_ok[i]), weight=float(w[i]), similarity=float(col[i]),
                 contribution=float(contrib[i]), share=float(contrib[i] / score)) for i in idx if contrib[i] > 0]


def explain(row):
    hist_ = sorted(row.hist or [], key=lambda h: h[0])
    b = np.asarray([h[1] for h in hist_], np.int64)
    rr = np.asarray([h[0] for h in hist_], np.float64)
    p = np.searchsorted(src_ids, b)
    ok = (p < len(src_ids)) & (src_ids[np.minimum(p, len(src_ids) - 1)] == b)
    if not ok.any():
        return None
    w = (1.0 / ok.sum()) ** alpha * (0.5 ** (rr[ok] / decay) if decay > 0 else np.ones(ok.sum()))
    rows_ok, books_ok, r_ok = p[ok], b[ok], rr[ok]
    sub = S_rows[rows_ok]                                       # the user's source rows of S
    scores = np.asarray(sub.T @ w).ravel()          # same as graph.recommend: sum_i w_i * S[i, :]
    shelf = set(row.shelf or [])
    mask = np.isin(cat_ids, np.fromiter(shelf, np.int64, len(shelf)))
    scores[mask] = 0
    cand = np.flatnonzero(scores > 0)
    order = cand[np.lexsort((cat_ids[cand], -scores[cand]))][:10]
    top = [dict(book_id=int(cat_ids[c]), score=float(scores[c])) for c in order]
    if chosen:                                                  # every top-10 book with its paths
        for t, c in zip(top, order):
            t["paths"] = paths_of(sub, c, w, books_ok, r_ok, scores[c], 3)
    pop = [int(x) for x in ranked if x not in shelf][:10]
    targets_u = tg.get(row.user_id, set())
    hits = []
    for rank, c in enumerate(order, 1):
        j = int(cat_ids[c])
        if j not in targets_u:
            continue
        hits.append(dict(book_id=j, rank=rank, score=float(scores[c]),
                         paths=paths_of(sub, c, w, books_ok, r_ok, scores[c])))
    return dict(user_id=int(row.user_id), shelf_size=len(shelf), targets=sorted(targets_u),
                recent=[dict(book_id=int(x), recency=int(y), in_graph=bool(o)) for x, y, o in zip(b[:15], rr[:15], ok[:15])],
                weights={int(x): float(z) for x, z in zip(books_ok, w)},
                graph=top, popularity=pop, hits=hits,
                popularity_hits=[j for j in pop if j in targets_u])


out = []
n_scored = 0
order_users = [r.user_id for r in users.orderBy(F.xxhash64("user_id"), "user_id").collect()]
for uid in order_users:
    row = rows.get(uid)
    if row is None:
        continue
    e = explain(row)
    n_scored += 1
    if e and (e["hits"] or chosen):
        out.append(e)
    if len(out) >= args.keep and not chosen:
        break
print(f"scored {n_scored} users, {len(out)} with a graph hit", flush=True)

# co-readers: the strongest path of each kept user's first hit (+ every top-10 path with --users), one Spark job
pairs = {(e["hits"][0]["paths"][0]["source"], e["hits"][0]["book_id"])
         for e in out if e["hits"] and e["hits"][0]["paths"]}
for e in out if chosen else []:
    for t in e["graph"]:
        pairs.update((p["source"], t["book_id"]) for p in t["paths"])
books = sorted({x for p in pairs for x in p})
h = hist.filter(F.col("book_id").isin(books)).select("user_id", "book_id").cache()
readers = {r.book_id: r.n for r in h.groupBy("book_id").agg(F.count("*").alias("n")).collect()}
pairs_df = spark.createDataFrame(sorted(pairs), "source int, target int")
both = (h.withColumnRenamed("book_id", "source").join(h.withColumnRenamed("book_id", "target"), "user_id")
         .join(pairs_df, ["source", "target"]).groupBy("source", "target").agg(F.count("*").alias("n")))
counts = {(r.source, r.target): r.n for r in both.collect()}
co = {(i, j): dict(source=i, target=j, coreaders=counts.get((i, j), 0), readers_source=readers.get(i, 0),
                   readers_target=readers.get(j, 0)) for i, j in pairs}
for e in out:
    if e["hits"] and e["hits"][0]["paths"]:
        e["strongest_path"] = co[(e["hits"][0]["paths"][0]["source"], e["hits"][0]["book_id"])]
    for t in e["graph"] if chosen else []:
        for p in t["paths"]:
            p.update(coreaders=co[(p["source"], t["book_id"])]["coreaders"],
                     readers_source=readers.get(p["source"], 0), readers_target=readers.get(t["book_id"], 0))

res = dict(setting=cfg, pct=args.pct, stats=model["stats"], times=times, users_scored=n_scored,
           users_with_hit=len(out), users=out, catalog_size=len(cat_ids))
path = RESULTS / f"explain_{args.name}_p{args.pct}{'_selected' if chosen else ''}.json"
path.write_text(json.dumps(res, indent=1))
times["total_seconds"] = round(time.perf_counter() - t0, 1)
log_metric("graph_explain", dataset=args.name, pct=args.pct, **cfg, **times, users_scored=n_scored,
           users_with_hit=len(out), **model["stats"])
print("wrote", path, times, flush=True)
spark.stop()
