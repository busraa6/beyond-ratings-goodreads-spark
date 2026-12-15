"""Restricted-graph RP3beta pilot. Tune on validation; test is a separate, frozen-selection run.

Graph: last H distinct books per user before the phase cutoff, restricted to the N most popular recent books.
The final graph graph+popularity fallback is separately labelled from the raw RP3beta score.
No ALS training is performed. Graph preprocessing/index construction still costs time and memory.
"""
import argparse
import csv
import hashlib
import itertools
import json
import os
import platform
import time
import uuid
from pathlib import Path

import numpy as np
import scipy
from scipy import sparse
from pyspark.sql import Window, functions as F

from common import RESULTS, get_spark, log_metric, measure, pq, set_parquet_root
from rp3b_core import transitions, similarity, recommend, popularity_recommendations, rank_metrics


def fingerprint(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def edge_blocks(iterator):
    users, items = [], []
    for row in iterator:
        users.append(row.user_id)
        items.append(row.item_index)
    if users:
        yield np.asarray(users, dtype=np.int32), np.asarray(items, dtype=np.int32)


def score_model(pui, weights, book_ids, records, popularity):
    output = []
    catalog_set = set(book_ids.tolist())
    for user in records:
        uid, truth, seen = user["user_id"], user["targets"], user["seen"]
        raw, filled = recommend(pui[uid], weights, book_ids, seen, popularity)
        baseline = popularity_recommendations(popularity, seen)
        raw_r, raw_ap = rank_metrics(raw, truth)
        fill_r, fill_ap = rank_metrics(filled, truth)
        pop_r, pop_ap = rank_metrics(baseline, truth)
        output.append(dict(user_id=uid, graph_recall=raw_r, graph_ap=raw_ap,
                           graph_plus_popularity_recall=fill_r, graph_plus_popularity_ap=fill_ap,
                           popularity_recall=pop_r, popularity_ap=pop_ap,
                           raw_count=len(raw), filled_count=len(filled), popularity_count=len(baseline),
                           fallback_items=len(filled) - len(raw), graph_history=int(pui[uid].nnz),
                           target_count=len(truth), targets_in_catalog=len(set(truth) & catalog_set)))
    summary = {key: float(np.mean([r[key] for r in output])) for key in
               ("graph_recall", "graph_ap", "graph_plus_popularity_recall", "graph_plus_popularity_ap",
                "popularity_recall", "popularity_ap")}
    summary.update(eval_users=len(output), users_needing_fallback=sum(r["fallback_items"] > 0 for r in output),
                   users_without_graph_history=sum(r["graph_history"] == 0 for r in output),
                   users_under_10_raw=sum(r["raw_count"] < 10 for r in output),
                   users_under_10_filled=sum(r["filled_count"] < 10 for r in output),
                   target_catalog_coverage=sum(r["targets_in_catalog"] for r in output)
                                           / sum(r["target_count"] for r in output))
    return summary, output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parquet-root", required=True)
    parser.add_argument("--phase", choices=("validation", "test"), default="validation")
    parser.add_argument("--selection", type=Path, help="Frozen validation selection, required for test")
    parser.add_argument("--pct", type=int, default=10)
    parser.add_argument("--catalog-size", type=int, default=2000)
    parser.add_argument("--history", type=int, default=200)
    parser.add_argument("--neighbours", type=int, default=100)
    parser.add_argument("--block-rows", type=int, default=64)
    parser.add_argument("--max-users", type=int, default=1000, help="0 = all warm-start users in the phase")
    parser.add_argument("--alphas", default="0.5,1.0")
    parser.add_argument("--betas", default="0,0.3,0.6")
    args = parser.parse_args()
    code_hash = fingerprint(__file__)
    core_hash = fingerprint(Path(__file__).with_name("rp3b_core.py"))
    if args.phase == "test":
        if args.selection is None:
            parser.error("Test requires --selection from a completed validation run")
        frozen = json.loads(args.selection.read_text())
        if frozen["code_sha256"] != code_hash or frozen["core_sha256"] != core_hash:
            parser.error("Code changed since validation; validate this version first")
        for key in ("pct", "catalog_size", "history", "neighbours"):
            setattr(args, key, frozen[key])
        configurations = [(frozen["alpha"], frozen["beta"])]
    else:
        configurations = list(itertools.product([float(v) for v in args.alphas.split(",")],
                                                 [float(v) for v in args.betas.split(",")]))
    if not configurations or args.pct != 10 or not 20 <= args.catalog_size <= 20000:
        parser.error("This pilot requires p10 and a catalog of 20..20000 books")
    if not 1 <= args.history <= 200 or args.neighbours < 1 or args.block_rows < 1 or args.max_users < 0:
        parser.error("Invalid graph limits")
    os.environ.setdefault("METRICS_FILE", "metrics_graph.jsonl")
    set_parquet_root(args.parquet_root)
    spark = get_spark("graph_rp3beta")
    cutoff = "2017-07-01" if args.phase == "validation" else "2017-09-01"
    run_id = str(uuid.uuid4())
    base = dict(run_id=run_id, dataset="interactions", pct=args.pct, phase=args.phase, cutoff=cutoff,
                catalog_size=args.catalog_size, history=args.history, neighbours=args.neighbours,
                block_rows=args.block_rows, max_eval_users=args.max_users, seed=42,
                variant="restricted_graph_last_history_top_recent_catalog_top_neighbours",
                python=platform.python_version(), numpy=np.__version__, scipy=scipy.__version__, spark=spark.version,
                code_sha256=code_hash, core_sha256=core_hash, window_days=62,
                selection_metric="graph_plus_popularity_ap", scope="pilot, not full-data final experiment")
    try:
        with measure("graph_prepare", **base) as metric:
            full_train = spark.read.parquet(pq("splits", "interactions_p10", "train"))
            train = full_train.filter(F.col("date_added") < cutoff)
            # In validation phase the stored test directory is never opened.
            after = (full_train.filter((F.col("date_added") >= cutoff) & (F.col("date_added") < "2017-09-01"))
                     if args.phase == "validation" else
                     spark.read.parquet(pq("splits", "interactions_p10", "test")))
            seen = train.select("user_id", "book_id").distinct()
            targets = (after.select("user_id", "book_id").distinct()
                            .join(seen.select("book_id").distinct(), "book_id", "left_semi")
                            .join(seen, ["user_id", "book_id"], "left_anti")
                            .join(seen.select("user_id").distinct(), "user_id", "left_semi").cache())
            users = targets.select("user_id").distinct().orderBy(F.xxhash64("user_id"), "user_id")
            if args.max_users:
                users = users.limit(args.max_users)
            users = users.cache()
            if users.count() < 2:
                raise ValueError("Too few eligible users")
            target_rows = (targets.join(users, "user_id", "left_semi").groupBy("user_id")
                                  .agg(F.collect_set("book_id").alias("targets")))
            shelf_rows = (seen.join(users, "user_id", "left_semi").groupBy("user_id")
                              .agg(F.collect_set("book_id").alias("seen")))
            records = [row.asDict() for row in target_rows.join(shelf_rows, "user_id").collect()]
            records.sort(key=lambda r: r["user_id"])
            recent = (train.filter(F.col("date_added") >= F.date_sub(F.lit(cutoff), 62))
                           .groupBy("book_id").agg(F.count("*").alias("n")).cache())
            ordered = recent.orderBy(F.col("n").desc(), "book_id")
            fetch = args.catalog_size
            popularity = [int(row.book_id) for row in ordered.limit(fetch).select("book_id").collect()]
            book_ids = np.asarray(sorted(popularity), dtype=np.int32)
            if len(book_ids) < 20:
                raise ValueError("Too few candidate books")
            # Expand the BASELINE only when needed. The graph catalog stays fixed.
            while any(len(popularity_recommendations(popularity, row["seen"])) < 10 for row in records):
                if len(popularity) < fetch:
                    break
                fetch *= 2
                popularity = [int(row.book_id) for row in ordered.limit(fetch).select("book_id").collect()]
            catalog = spark.createDataFrame([(int(book), index) for index, book in enumerate(book_ids)],
                                            "book_id int, item_index int")
            # Last H across ALL train books, THEN restrict to candidate items. Exclusion still uses full shelves.
            latest = train.groupBy("user_id", "book_id").agg(F.max("date_added").alias("last_added"))
            window = Window.partitionBy("user_id").orderBy(F.col("last_added").desc(), "book_id")
            edges = (latest.withColumn("recency", F.row_number().over(window)).filter(F.col("recency") <= args.history)
                           .join(F.broadcast(catalog), "book_id").select("user_id", "item_index"))
            blocks = edges.rdd.mapPartitions(edge_blocks).collect()
            if not blocks:
                raise ValueError("Restricted graph has no edges")
            row_indices = np.concatenate([block[0] for block in blocks])
            col_indices = np.concatenate([block[1] for block in blocks])
            max_uid = max(int(row_indices.max()), max(int(row["user_id"]) for row in records))
            if max_uid >= 10000000 or row_indices.min() < 0:
                raise ValueError("Unexpected user ID range")
            graph = sparse.csr_matrix((np.ones(len(row_indices), dtype=np.float32), (row_indices, col_indices)),
                                      shape=(max_uid + 1, len(book_ids)))
            graph.sum_duplicates()
            graph.data[:] = 1.0
            del blocks, row_indices, col_indices
            metric.update(graph_edges=int(graph.nnz), graph_user_rows=graph.shape[0], books=graph.shape[1],
                          eval_users=len(records), graph_bytes=int(graph.data.nbytes + graph.indices.nbytes + graph.indptr.nbytes))
        print(f"GRAPH READY: {graph.nnz:,} edges; {graph.shape[1]:,} books; {len(records):,} eval users", flush=True)
        best, best_rows, summaries = None, None, []
        for alpha, beta in configurations:
            print(f"RP3beta alpha={alpha}, beta={beta}", flush=True)
            pui, piu, degrees = transitions(graph, alpha)
            with measure("graph_build", **base, alpha=alpha, beta=beta) as metric:
                weights = similarity(pui, piu, degrees, beta, args.neighbours, args.block_rows)
                metric.update(similarity_edges=int(weights.nnz),
                              similarity_bytes=int(weights.data.nbytes + weights.indices.nbytes + weights.indptr.nbytes))
            with measure("graph_evaluate", **base, alpha=alpha, beta=beta) as metric:
                summary, output = score_model(pui, weights, book_ids, records, popularity)
                metric.update(summary)
            summary.update(alpha=alpha, beta=beta)
            summaries.append(summary)
            if best is None or summary["graph_plus_popularity_ap"] > best["graph_plus_popularity_ap"]:
                best, best_rows = summary, output
            del weights, pui, piu
        report = dict(base, results=summaries, chosen=best,
                      interpretation="Validation selects parameters only. Raw graph and graph+popularity are distinct methods. "
                                     "Targets outside the candidate catalog remain in evaluation. No ALS comparison has run here.")
        (RESULTS / f"graph_{args.phase}_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        with (RESULTS / f"graph_{args.phase}_users.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(best_rows[0]))
            writer.writeheader()
            writer.writerows(best_rows)
        if args.phase == "validation":
            selection = dict(base, alpha=best["alpha"], beta=best["beta"], validation_users=len(records))
            (RESULTS / "graph_selection.json").write_text(json.dumps(selection, indent=2), encoding="utf-8")
        log_metric("graph_summary", **report)
        print(json.dumps(report, indent=2), flush=True)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
