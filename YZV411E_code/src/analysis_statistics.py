"""Paired user-level bootstrap and candidate coverage; never infer CIs from aggregate metrics.

CSV columns: user_id, als_recall, als_ap, popularity_recall, popularity_ap,
exact_count, exact_in_catalog, target_count, targets_in_catalog.
Use the SAME users, split and saved model. Include zero-hit users.
"""
import argparse
import csv
import json
from pathlib import Path

import numpy as np


def user_metrics(recommendations, targets, k=10):
    """Recall and AP match evaluation.py, including users with no relevant recommendations."""
    targets = set(targets)
    recs = list(recommendations)[:k]
    if not targets or len(set(recs)) != len(recs):
        raise ValueError("Require nonempty targets and unique recommendations")
    hits, precision_sum = 0, 0.0
    for rank, book in enumerate(recs, 1):
        if book in targets:
            hits += 1
            precision_sum += hits / rank
    return hits / len(targets), precision_sum / min(len(targets), k)


def paired_bootstrap(differences, repeats=2000, seed=42):
    differences = np.asarray(differences, dtype=np.float64)
    if differences.ndim != 1 or differences.size < 2 or not np.isfinite(differences).all():
        raise ValueError("Require at least two finite paired user differences")
    if repeats < 100:
        raise ValueError("Use at least 100 bootstrap repeats")
    rng = np.random.default_rng(seed)
    means = np.empty(repeats)
    for start in range(0, repeats, 16):
        stop = min(start + 16, repeats)
        indices = rng.integers(0, differences.size, size=(stop - start, differences.size))
        means[start:stop] = differences[indices].mean(axis=1)
    low, high = np.quantile(means, [0.025, 0.975])
    return dict(mean_difference=float(differences.mean()), ci95=[float(low), float(high)],
                interval_excludes_zero=bool(low > 0 or high < 0), users=int(differences.size),
                bootstrap_repeats=repeats, seed=seed,
                method="paired user resampling, percentile interval; not a p-value")


def analyze(rows, repeats=2000, seed=42):
    if len(rows) < 2 or len({str(row["user_id"]) for row in rows}) != len(rows):
        raise ValueError("Require at least two rows and exactly one row per user")
    result = {}
    for label, left, right in (("recall_at_10", "als_recall", "popularity_recall"),
                               ("map_at_10", "als_ap", "popularity_ap")):
        als = np.array([float(row[left]) for row in rows])
        pop = np.array([float(row[right]) for row in rows])
        if not (np.isfinite(als).all() and np.isfinite(pop).all()
                and ((als >= 0) & (als <= 1)).all() and ((pop >= 0) & (pop <= 1)).all()):
            raise ValueError("Metrics must be finite and between zero and one")
        result[label] = dict(als_mean=float(als.mean()), popularity_mean=float(pop.mean()),
                             paired=paired_bootstrap(als - pop, repeats, seed))
    counts = {key: np.array([float(row[key]) for row in rows]) for key in
              ("exact_count", "exact_in_catalog", "target_count", "targets_in_catalog")}
    if any(not np.isfinite(value).all() or (value < 0).any() or (value != np.floor(value)).any()
           for value in counts.values()):
        raise ValueError("Coverage counts must be nonnegative finite integers")
    if ((counts["exact_in_catalog"] > counts["exact_count"]).any()
            or (counts["targets_in_catalog"] > counts["target_count"]).any()
            or (counts["target_count"] == 0).any() or (counts["exact_count"] > 10).any()):
        raise ValueError("Invalid coverage numerator, target count or exact top-10 count")
    n_exact, n_target = counts["exact_count"].sum(), counts["target_count"].sum()
    result["candidate_catalog_coverage"] = dict(
        exact_top10_micro=float(counts["exact_in_catalog"].sum() / n_exact) if n_exact else None,
        heldout_targets_micro=float(counts["targets_in_catalog"].sum() / n_target),
        users_missing_exact_items=int((counts["exact_in_catalog"] < counts["exact_count"]).sum()),
        users_without_exact_recommendations=int((counts["exact_count"] == 0).sum()),
        users_with_fewer_than_ten_exact=int((counts["exact_count"] < 10).sum()),
        exact_recommendations=int(n_exact), heldout_targets=int(n_target))
    result["limitations"] = ("Inference is conditional on this trained model and this user set. "
                              "User bootstrap does not measure variation from retraining or changing the dataset. "
                              "A pilot sample is not the full test population. Do not tune on test results.")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    with args.input.open(encoding="utf-8-sig", newline="") as stream:
        report = analyze(list(csv.DictReader(stream)), args.repeats, args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
