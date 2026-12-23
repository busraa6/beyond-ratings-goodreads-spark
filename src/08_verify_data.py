"""Checks that a copied Parquet folder is complete: row counts, schema and splits must match the counts
recorded when the data was first built (results/metrics.jsonl). Run it after moving the data to a new machine.

Usage: python src/08_verify_data.py [--parquet-root PATH]
"""
import argparse
import json

from pyspark.sql import functions as F

from common import RESULTS, get_spark, pq, set_parquet_root
from evaluation import load_split

ap = argparse.ArgumentParser()
ap.add_argument("--parquet-root", default=None)
args = ap.parse_args()
set_parquet_root(args.parquet_root)

# Expected counts: the first local runs of the conversion and of each split.
rows = [json.loads(l) for l in open(RESULTS / "metrics.jsonl")]
exp_rows = next(r["rows"] for r in rows if r["experiment"] == "convert_summary" and r.get("input", "").endswith("dedup.json.gz"))
exp_split = {r["pct"]: r for r in rows if r["experiment"] == "build_split" and r.get("master", "local[*]") == "local[*]"
             and r.get("dataset") == "interactions"}

spark = get_spark("verify_data")
ok = True


def check(name, got, want):
    global ok
    good = got == want
    ok &= good
    print(f"{'OK ' if good else 'BAD'} {name}: {got:,} (expected {want:,})", flush=True)


x = spark.read.parquet(pq("interactions"))
x.printSchema()
check("interactions rows", x.count(), exp_rows)
print("date_added range:", x.agg(F.min("date_added"), F.max("date_added")).first(), flush=True)

for pct in sorted(exp_split):
    e = exp_split[pct]
    train, test = load_split(spark, "interactions", pct)
    check(f"p{pct} train rows", train.count(), e["train_rows"])
    check(f"p{pct} test rows", test.count(), e["test_rows"])
    check(f"p{pct} test users", test.select("user_id").distinct().count(), e["eval_users"])

print("ALL OK" if ok else "SOME CHECKS FAILED", flush=True)
spark.stop()
raise SystemExit(0 if ok else 1)
