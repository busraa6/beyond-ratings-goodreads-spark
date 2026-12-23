"""Audit Spark and NumPy unseen top-10 on ONE trained model and a small deterministic user sample.

This is a correctness check. Timing includes audit work and must not be compared to old scoring benchmarks.
No split files are changed and no tuning is performed on test data.
"""
import argparse
import csv
import hashlib
import json
import os
import platform
import sys
import uuid
from pathlib import Path

import numpy as np
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import RESULTS, get_spark, log_metric, measure, pq, set_parquet_root
from evaluation import CUTOFF, evaluate, load_split, top_k_excluding_seen
from scoring_checks import unseen_partition
from analysis_statistics import analyze, user_metrics


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--parquet-root", required=True)
    ap.add_argument("--name", default="interactions")
    ap.add_argument("--pct", type=int, default=10)
    ap.add_argument("--max-users", type=int, default=100)
    ap.add_argument("--rank", type=int, default=32)
    ap.add_argument("--alpha", type=float, default=10.0)
    ap.add_argument("--reg", type=float, default=0.1)
    ap.add_argument("--iters", type=int, default=10)
    ap.add_argument("--blocks", type=int, default=10)
    ap.add_argument("--candidates", type=int, default=200)
    ap.add_argument("--check-p10-counts", action="store_true",
                    help="Require the recorded interactions 10%% split counts before training")
    args = ap.parse_args()
    if not 1 <= args.max_users <= 1000 or args.candidates < 10:
        ap.error("Use 1..1000 audit users and at least 10 initial candidates")
    os.environ.setdefault("METRICS_FILE", "metrics_verification.jsonl")
    set_parquet_root(args.parquet_root)
    spark = get_spark("verify_same_model")
    spark.sparkContext.addPyFile(str(Path(__file__).with_name("scoring_checks.py")))
    spark.sparkContext.setCheckpointDir(pq("_checkpoints_verification"))
    run_id = str(uuid.uuid4())
    cfg = dict(run_id=run_id, dataset=args.name, pct=args.pct, rank=args.rank, alpha=args.alpha,
               reg=args.reg, iters=args.iters, blocks=args.blocks, seed=42,
               purpose="correctness_audit_not_benchmark", python=platform.python_version(),
               numpy=np.__version__, spark=spark.version,
               java=spark._jvm.java.lang.System.getProperty("java.version"),
               code_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
               helper_sha256=hashlib.sha256(Path(__file__).with_name("scoring_checks.py").read_bytes()).hexdigest(),
               blas_threads={key: os.environ.get(key) for key in
                             ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS")})
    try:
        train, test = load_split(spark, args.name, args.pct)
        if args.check_p10_counts:
            if args.name != "interactions" or args.pct != 10:
                raise ValueError("Recorded counts apply only to interactions p10")
            observed = dict(train_rows=train.count(), test_rows=test.count(),
                            eval_users=test.select("user_id").distinct().count())
            expected = dict(train_rows=22123742, test_rows=435805, eval_users=28725)
            log_metric("verify_input_counts", **cfg, observed=observed, expected=expected,
                       passed=observed == expected)
            if observed != expected:
                raise ValueError(f"Split counts differ: {observed}; expected {expected}")
        users = (test.select("user_id").distinct().orderBy(F.xxhash64("user_id"), "user_id")
                     .limit(args.max_users).cache())
        n_users = users.count()
        if n_users == 0:
            raise ValueError("No evaluation users found")
        test = test.join(users, "user_id", "left_semi").cache()
        cfg["eval_users_scored"] = n_users
        with measure("verify_train", **cfg) as metric:
            model = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True,
                        rank=args.rank, regParam=args.reg, alpha=args.alpha, maxIter=args.iters,
                        numUserBlocks=args.blocks, numItemBlocks=args.blocks,
                        checkpointInterval=5, coldStartStrategy="drop", seed=42).fit(
                            train.select("user_id", "book_id", F.lit(1.0).alias("conf")))
            n_books = model.itemFactors.count()
            user_f = (model.userFactors.join(users, F.col("id") == F.col("user_id"))
                           .select("user_id", "features").cache())
            with_factors = user_f.count()
            metric.update(books=n_books, users_with_factors=with_factors)
        if with_factors != n_users or n_books == 0:
            raise ValueError("Audit requires factors for every sampled user and a nonempty catalog")

        sampled_seen = train.join(users, "user_id", "left_semi").select("user_id", "book_id").distinct().cache()
        shelves = {int(row.user_id): row.books for row in
                   sampled_seen.groupBy("user_id").agg(F.collect_set("book_id").alias("books")).collect()}
        user_ids = [int(row.user_id) for row in users.collect()]
        # Spark baseline: expand only deficient users until ten unseen books or catalog exhaustion.
        reference, rounds, pending = {}, [], user_ids
        candidates = min(args.candidates, n_books)
        while pending:
            subset = spark.createDataFrame([(uid,) for uid in pending], "user_id int")
            scored = (model.recommendForUserSubset(subset, candidates)
                           .select("user_id", F.explode("recommendations").alias("r"))
                           .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score")))
            recs = top_k_excluding_seen(scored, sampled_seen)
            current = {uid: [] for uid in pending}
            for row in recs.collect():
                current[int(row.user_id)].append((int(row.rank), int(row.book_id)))
            next_pending = []
            for uid, items in current.items():
                reference[uid] = [book for _, book in sorted(items)]
                if len(items) < 10 and candidates < n_books:
                    next_pending.append(uid)
            rounds.append(dict(candidates=candidates, users=len(pending), deficient=len(next_pending)))
            pending = next_pending
            candidates = min(n_books, candidates * 2)
        print("Adaptive Spark rounds:", rounds, flush=True)

        # A single global ID sort is acceptable for this small correctness audit, outside any benchmark.
        def factor_blocks(iterator):
            ids, vectors = [], []
            for row in iterator:
                ids.append(row.id)
                vectors.append(row.features)
            if ids:
                yield np.asarray(ids, dtype=np.int32), np.asarray(vectors, dtype=np.float32)
        blocks = model.itemFactors.rdd.mapPartitions(factor_blocks).collect()
        item_ids = np.concatenate([block[0] for block in blocks])
        item_matrix = np.concatenate([block[1] for block in blocks])
        del blocks
        ordering = np.argsort(item_ids)
        item_ids, item_matrix = item_ids[ordering], item_matrix[ordering]
        del ordering
        bc = spark.sparkContext.broadcast((item_ids, item_matrix, shelves))
        def score_partition(iterator):
            ids, matrix, seen = bc.value
            return unseen_partition(iterator, ids, matrix, seen, k=10, batch_users=1)
        audit_rdd = user_f.select("user_id", "features").repartition(4).rdd.mapPartitions(score_partition)
        audit = spark.createDataFrame(audit_rdd, "user_id int, book_id int, rank int, score float").cache()
        actual = {uid: [] for uid in user_ids}
        for row in audit.collect():
            actual[int(row.user_id)].append((int(row.rank), int(row.book_id), float(row.score)))
        diagnostics, overlap_hits, reference_size = [], 0, 0
        for uid in sorted(user_ids):
            items = sorted(actual[uid])
            found, wanted = [book for _, book, _ in items], reference[uid]
            overlap_hits += len(set(found) & set(wanted))
            reference_size += len(wanted)
            available = n_books - int(np.isin(item_ids, shelves.get(uid, ())).sum())
            expected = min(10, available)
            diagnostics.append(dict(user_id=uid, spark_books=wanted, broadcast_books=found,
                                    ordered_match=found == wanted, expected_count=expected,
                                    actual_count=len(found), spark_count=len(wanted),
                                    seen_leaks=len(set(found) & set(shelves.get(uid, ())))))
        reference_df = spark.createDataFrame(
            [(uid, book, rank) for uid, books in reference.items() for rank, book in enumerate(books, 1)],
            "user_id int, book_id int, rank int")
        report = dict(cfg, adaptive_rounds=rounds, books=n_books,
                      ordered_match_users=sum(r["ordered_match"] for r in diagnostics),
                      overlap_at_10=overlap_hits / max(reference_size, 1),
                      coverage_failures=sum(r["actual_count"] != r["expected_count"] for r in diagnostics),
                      spark_coverage_failures=sum(r["spark_count"] != r["expected_count"] for r in diagnostics),
                      seen_leaks=sum(r["seen_leaks"] for r in diagnostics),
                      spark_quality=evaluate(reference_df, test), broadcast_quality=evaluate(audit, test))
        report["passed"] = (report["ordered_match_users"] == n_users and not report["coverage_failures"]
                            and not report["spark_coverage_failures"] and not report["seen_leaks"])
        report["interpretation"] = ("PASS applies only to this sampled user set and model. Mismatches can arise "
                                    "from float precision or boundary ties and must be inspected; no automatic equivalence claim.")
        RESULTS.mkdir(exist_ok=True)
        (RESULTS / "verification_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        (RESULTS / "verification_users.json").write_text(json.dumps(diagnostics, indent=2), encoding="utf-8")
        # Pilot analyses 3/4 from NEXT_STEPS: user-level quality and candidate-catalog coverage.
        # The 20k size is fixed for this audit; it is NOT chosen using the test results here.
        recent_counts = (train.filter(F.col("date_added") >= F.date_sub(F.lit(CUTOFF), 62))
                             .groupBy("book_id").agg(F.count("*").alias("popularity")).cache())
        ranked_recent = recent_counts.orderBy(F.col("popularity").desc(), F.col("book_id"))
        limit = 20000
        ranked_ids = [int(row.book_id) for row in ranked_recent.limit(limit).select("book_id").collect()]
        catalog = set(ranked_ids)
        pop_recs = {}
        while True:
            for uid in user_ids:
                seen_set = set(shelves.get(uid, ()))
                pop_recs[uid] = []
                for book in ranked_ids:
                    if book not in seen_set:
                        pop_recs[uid].append(book)
                        if len(pop_recs[uid]) == 10:
                            break
            if all(len(recs) == 10 for recs in pop_recs.values()) or len(ranked_ids) < limit:
                break
            limit *= 2
            ranked_ids = [int(row.book_id) for row in ranked_recent.limit(limit).select("book_id").collect()]
        targets = {uid: set() for uid in user_ids}
        for row in test.collect():
            targets[int(row.user_id)].add(int(row.book_id))
        user_rows = []
        for uid in sorted(user_ids):
            exact_books = [book for _, book, _ in sorted(actual[uid])]
            als_recall, als_ap = user_metrics(exact_books, targets[uid])
            pop_recall, pop_ap = user_metrics(pop_recs[uid], targets[uid])
            user_rows.append(dict(user_id=uid, als_recall=als_recall, als_ap=als_ap,
                                  popularity_recall=pop_recall, popularity_ap=pop_ap,
                                  exact_count=len(exact_books), exact_in_catalog=len(set(exact_books) & catalog),
                                  target_count=len(targets[uid]), targets_in_catalog=len(targets[uid] & catalog)))
        with (RESULTS / "verification_user_metrics.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(user_rows[0]))
            writer.writeheader()
            writer.writerows(user_rows)
        if n_users >= 2:
            pilot = analyze(user_rows)
            pilot.update(run_id=run_id, scope="100-user default pilot, not final population inference",
                         sampled_users=n_users, candidate_catalog_size=len(catalog),
                         candidate_selection="top 20000 recent books, fixed before this audit",
                         baseline="recent 62-day popularity, adaptive unseen top10",
                         model_verification_passed=report["passed"])
            (RESULTS / "pilot_analysis.json").write_text(json.dumps(pilot, indent=2), encoding="utf-8")
        log_metric("verify_same_model", **report)
        bc.destroy()
        print(json.dumps(report, indent=2), flush=True)
        return 0 if report["passed"] else 2
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
