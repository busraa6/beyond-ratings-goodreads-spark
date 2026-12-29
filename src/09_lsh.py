"""Step 9: approximate top-K with LSH, compared with exact ALS scoring.

ALS scores a (user, book) pair with the inner product of their factors, so the exact top-K scores every
user against every book. LSH only scores the books that land in the same hash bucket as the user.

1. Transform (Bachrach et al., 2014; Neyshabur & Srebro, 2015), which turns "largest inner product"
   into "nearest neighbour". With M = the largest book-factor norm, every vector is made unit length:
       book  y -> [y / M, sqrt(1 - |y|^2 / M^2)]
       user  x -> [x / |x|, 0]                     (scaling a user does not change its ranking)
   then |x' - y'|^2 = 2 - 2 x.y / (|x| M), so the closest books are the ones with the largest score.
2. Norm-ranging (Yan et al., 2018), --ranges R: the transform above works badly when book norms are
   very uneven. A few (mostly popular) books have long vectors; most have short ones and then all get
   almost the same last coordinate, so they crowd into the same buckets while the long-vector books,
   the ones worth recommending, rarely meet a user. With R > 1 the books are split into R equal-size
   groups by norm and each group uses its own M (the largest norm in that group). R = 1 is the plain
   transform. The hash functions are shared, so one join finds the candidates of all groups.
   (Poetry test, Dec 2026: R = 8 found exactly the same top-10 books as R = 1, only with more
   candidates, so the default is R = 1. Kept as an option for the full data.)
3. Spark's BucketedRandomProjectionLSH hashes every vector with bands*rows random projections
   (bucket width --bucket-rel, on unit vectors). A user and a book are candidates if all `rows` hashes
   of at least one band are equal (AND inside a band, OR over bands: more rows = fewer candidates,
   more bands = more candidates). A bucket width >= 1 keeps only the sign of each projection
   (sign random projections / SimHash, Charikar 2002), because every projection of a unit vector is in
   [-1, 1]. On poetry this was clearly better than narrow buckets (overlap@10 0.49 with 11% of the books
   as candidates, against 0.47 with 30% for width 0.2), so it is the default.
4. Candidates are scored with the real inner product; books already on the shelf are removed; top 10.

Reported per setting: candidates per user (and as a share of all books), the share of the exact top-10
that LSH also finds (overlap@10), users with fewer than 10 LSH results, Recall@10 / MAP@10, and
(lsh_approx_timing / lsh_exact_timing) the time of candidate generation + scoring + top-10 alone.
The ALS model is trained once; every LSH setting of the grid reuses it.

Usage: python src/09_lsh.py --pct 10 [--rank 32 --alpha 10] [--ranges 1 --bands 16,32 --rows 6,8 --bucket-rel 1.0]
"""
import argparse
import itertools
import time

from pyspark.ml.feature import BucketedRandomProjectionLSH
from pyspark.ml.functions import array_to_vector, vector_to_array
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import executor_peak_memory, get_spark, log_metric, measure, pq, set_parquet_root
from evaluation import CUTOFF, evaluate, load_split, top_k_excluding_seen

ap = argparse.ArgumentParser()
ap.add_argument("--name", default="interactions")
ap.add_argument("--pct", type=int, default=10)
ap.add_argument("--rank", type=int, default=32)
ap.add_argument("--reg", type=float, default=0.1)
ap.add_argument("--alpha", type=float, default=10.0)
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--blocks", type=int, default=10)
ap.add_argument("--weights", default="0,0,0", help="w_read,w_rating,w_review (0,0,0 = plain ALS)")
ap.add_argument("--candidates", type=int, default=200, help="exact scoring shortlist, as in 05_als.py")
ap.add_argument("--ranges", default="1", help="comma list: norm ranges (1 = plain transform)")
ap.add_argument("--bands", default="16,32", help="comma list: OR-groups of hashes")
ap.add_argument("--rows", default="6,8", help="comma list: hashes per band that must all match")
ap.add_argument("--bucket-rel", default="1.0",
                help="comma list: bucket width (vectors have length 1; >= 1 means sign hashing)")
ap.add_argument("--no-timing", action="store_true", help="skip the separate timing runs (quality only)")
ap.add_argument("--max-users", type=int, default=0, help="score only this many eval users (0 = all)")
ap.add_argument("--seed", type=int, default=7)
ap.add_argument("--parquet-root", default=None, help="e.g. gs://bucket/parquet on Dataproc")
ap.add_argument("--workers", type=int, default=0, help="cluster workers, recorded in metrics (0 = local)")
args = ap.parse_args()
set_parquet_root(args.parquet_root)

w = [float(x) for x in args.weights.split(",")]
assert len(w) == 3, "--weights needs w_read,w_rating,w_review"

spark = get_spark("lsh")
on_gcs = (args.parquet_root or "").startswith("gs://")
spark.sparkContext.setCheckpointDir("hdfs:///tmp/als_checkpoints" if on_gcs else pq("_checkpoints"))
train, test = load_split(spark, args.name, args.pct)
seen = train.select("user_id", "book_id")

users = test.select("user_id").distinct()
if args.max_users:
    users = users.orderBy(F.xxhash64("user_id")).limit(args.max_users)
users = users.cache()
test = test.join(users, "user_id", "left_semi").cache()

base = dict(dataset=args.name, pct=args.pct, rank=args.rank, reg=args.reg, alpha=args.alpha, iters=args.iters,
            blocks=args.blocks, weighted=any(w), w_read=w[0], w_rating=w[1], w_review=w[2],
            workers=args.workers, eval_users_scored=users.count())

# ---- ALS model (trained once) ----
if any(w):
    known = F.col("date_updated") < F.lit(CUTOFF)
    sig = lambda c: F.when(known & c, 1.0).otherwise(0.0)
    conf = 1 + w[0] * sig(F.col("is_read")) + w[1] * sig(F.col("rating") >= 4) + w[2] * sig(F.col("is_reviewed"))
else:
    conf = F.lit(1.0)
with measure("lsh_als_train", **base) as m:
    model = ALS(userCol="user_id", itemCol="book_id", ratingCol="conf", implicitPrefs=True,
                rank=args.rank, regParam=args.reg, alpha=args.alpha, maxIter=args.iters,
                numUserBlocks=args.blocks, numItemBlocks=args.blocks, checkpointInterval=5,
                coldStartStrategy="drop", seed=42).fit(train.select("user_id", "book_id", conf.alias("conf")))
    item_f = model.itemFactors.select(F.col("id").alias("book_id"), F.col("features").cast("array<double>").alias("f")).cache()
    user_f = (model.userFactors.join(users, F.col("id") == F.col("user_id"))
                   .select("user_id", F.col("features").cast("array<double>").alias("f")).cache())
    m["books"] = n_books = item_f.count()
    m["users_with_factors"] = user_f.count()


def dot(a, b):
    return F.aggregate(F.zip_with(a, b, lambda x, y: x * y), F.lit(0.0), lambda s, v: s + v)


def top_k(scored):
    return top_k_excluding_seen(scored, seen)


# ---- exact scoring (same method as 05_als.py) ----
with measure("lsh_exact", **base) as m:
    scored = (model.recommendForUserSubset(users, args.candidates)
                   .select("user_id", F.explode("recommendations").alias("r"))
                   .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score")))
    exact = top_k(scored).cache()
    m.update(evaluate(exact, test))
    if args.workers:
        m["_post"] = lambda: executor_peak_memory(spark)

# ---- transform to unit vectors (with norm-ranging) ----
item_n = item_f.withColumn("n", F.sqrt(dot(F.col("f"), F.col("f")))).cache()
M = item_n.agg(F.max("n")).first()[0]
users_t = user_f.select(
    F.col("user_id").alias("id"),
    array_to_vector(F.concat(F.transform("f", lambda x: x / F.sqrt(dot(F.col("f"), F.col("f")))),
                             F.array(F.lit(0.0)))).alias("v"))


def items_unit(n_ranges):
    """Books as unit vectors [y / M_r, sqrt(1 - |y|^2 / M_r^2)], M_r = largest norm in the book's norm range."""
    if n_ranges <= 1:
        x = item_n.withColumn("Mr", F.lit(M))
    else:
        qs = item_n.approxQuantile("n", [i / n_ranges for i in range(1, n_ranges)], 0.001)
        rng = sum((F.when(F.col("n") > q, 1).otherwise(0) for q in qs), F.lit(0))
        x = item_n.withColumn("range", rng)
        x = x.join(F.broadcast(x.groupBy("range").agg(F.max("n").alias("Mr"))), "range")
    return x.select(
        F.col("book_id").alias("id"),
        array_to_vector(F.concat(F.transform("f", lambda v: v / F.col("Mr")),
                                 F.array(F.sqrt(F.greatest(1 - (F.col("n") / F.col("Mr")) ** 2, F.lit(0.0))))))
        .alias("v"))


def band_keys(model_lsh, df, rows):
    """(id, band, key): key joins the `rows` hash values of one band into a string."""
    h = (model_lsh.transform(df).select("id", F.posexplode("hashes").alias("t", "h"))
                  .select("id", (F.col("t") / rows).cast("int").alias("band"), "t",
                          vector_to_array("h")[0].cast("long").alias("hv")))
    return (h.groupBy("id", "band")
             .agg(F.sort_array(F.collect_list(F.struct("t", "hv"))).alias("s"))
             .select("id", "band", F.concat_ws(",", F.col("s.hv").cast("array<string>")).alias("key")))


ints = lambda s: [int(x) for x in s.split(",")]
for n_ranges, bands, rows, rel in itertools.product(ints(args.ranges), ints(args.bands), ints(args.rows),
                                                    [float(x) for x in args.bucket_rel.split(",")]):
    cfg = dict(base, ranges=n_ranges, bands=bands, rows=rows, bucket_rel=rel, M=round(M, 4))
    print(f"LSH ranges={n_ranges} bands={bands} rows={rows} bucket_rel={rel}", flush=True)
    items_t = items_unit(n_ranges)
    with measure("lsh_approx", **cfg) as m:
        lsh = BucketedRandomProjectionLSH(inputCol="v", outputCol="hashes", bucketLength=rel,
                                          numHashTables=bands * rows, seed=args.seed).fit(items_t)
        ik = band_keys(lsh, items_t, rows).withColumnRenamed("id", "book_id")
        uk = band_keys(lsh, users_t, rows).withColumnRenamed("id", "user_id")
        pairs = uk.join(ik, ["band", "key"]).select("user_id", "book_id").distinct().cache()
        n_pairs = pairs.count()
        scored = (pairs.join(user_f, "user_id").join(item_f.withColumnRenamed("f", "g"), "book_id")
                       .select("user_id", "book_id", dot(F.col("f"), F.col("g")).alias("score")))
        approx = top_k(scored).cache()
        m.update(evaluate(approx, test))
        n_users = base["eval_users_scored"]
        m["candidates_per_user"] = round(n_pairs / max(n_users, 1), 1)
        m["candidate_share"] = round(n_pairs / max(n_users, 1) / max(n_books, 1), 5)
        per_user = approx.groupBy("user_id").count()
        m["users_under_10"] = n_users - per_user.filter("count >= 10").count()
        m["overlap@10"] = round(approx.join(exact, ["user_id", "book_id"]).count() / max(exact.count(), 1), 4)
        if args.workers:
            m["_post"] = lambda: executor_peak_memory(spark)
    pairs.unpersist()
    approx.unpersist()
    if args.no_timing:
        continue

    # Clean timing: candidate generation + scoring + top-10 only (no evaluation joins), comparable to lsh_exact.
    t0 = time.perf_counter()
    top_k(pairs.join(user_f, "user_id").join(item_f.withColumnRenamed("f", "g"), "book_id")
               .select("user_id", "book_id", dot(F.col("f"), F.col("g")).alias("score"))).count()
    log_metric("lsh_approx_timing", seconds=round(time.perf_counter() - t0, 2), **cfg)

exact.unpersist()
if args.no_timing:
    spark.stop()
    raise SystemExit(0)
t0 = time.perf_counter()
top_k(model.recommendForUserSubset(users, args.candidates)
           .select("user_id", F.explode("recommendations").alias("r"))
           .select("user_id", F.col("r.book_id").alias("book_id"), F.col("r.rating").alias("score"))).count()
log_metric("lsh_exact_timing", seconds=round(time.perf_counter() - t0, 2), **base)
spark.stop()
