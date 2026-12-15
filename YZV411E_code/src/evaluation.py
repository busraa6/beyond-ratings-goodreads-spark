"""Time-based split and top-K metrics (Recall@K, MAP@K), shared by the baseline and ALS scripts."""
from pyspark.sql import Window, functions as F
from pyspark.sql.utils import AnalysisException

from common import pq

CUTOFF = "2017-09-01"


def sample_users(df, pct):
    """Nested user sample: the 10% sample is a subset of the 25% one, and so on."""
    if pct >= 100:
        return df
    return df.filter(F.pmod(F.xxhash64("user_id"), F.lit(100)) < pct)


def split_path(name, pct):
    return pq("splits", f"{name}_p{pct}")


def build_split(spark, name, pct, cutoff=CUTOFF):
    """train: shelf additions before the cutoff.
    test : books added after the cutoff that the user had not shelved before and that appear in train,
           for users with training history (the 'eval users'). Cold-start users are counted separately."""
    x = sample_users(spark.read.parquet(pq(name)), pct).filter(F.col("date_added").isNotNull())
    train = x.filter(F.col("date_added") < cutoff)
    after = x.filter(F.col("date_added") >= cutoff)

    train_books = train.select("book_id").distinct()
    train_users = train.select("user_id").distinct()
    test_all = (after.join(train_books, "book_id", "left_semi")
                     .join(train.select("user_id", "book_id"), ["user_id", "book_id"], "left_anti")
                     .select("user_id", "book_id").distinct())
    test = test_all.join(train_users, "user_id", "left_semi")
    cold = test_all.join(train_users, "user_id", "left_anti")

    p = split_path(name, pct)
    train.write.mode("overwrite").parquet(f"{p}/train")
    test.write.mode("overwrite").parquet(f"{p}/test")
    stats = {
        "train_rows": spark.read.parquet(f"{p}/train").count(),
        "test_rows": spark.read.parquet(f"{p}/test").count(),
        "eval_users": spark.read.parquet(f"{p}/test").select("user_id").distinct().count(),
        "cold_start_users": cold.select("user_id").distinct().count(),
    }
    return stats


def load_split(spark, name, pct):
    """Reads a saved split. If a sample split (pct < 100) was never saved but the full split was, the sample is
    derived from the full split instead (see derive_split); this gives exactly what build_split would write."""
    p = split_path(name, pct)
    try:
        return spark.read.parquet(f"{p}/train"), spark.read.parquet(f"{p}/test")
    except AnalysisException:
        if pct >= 100:
            raise
        print(f"split {name}_p{pct} not found: deriving it from {name}_p100", flush=True)
        return derive_split(spark, name, pct)


def derive_split(spark, name, pct):
    """The pct% split from the full split. The samples are nested (same user hash), so the sample's training rows
    are the full training rows of the sampled users. Its test rows are the full test rows of those users whose book
    also appears in the sample's training data (build_split only keeps test books seen in training)."""
    p = split_path(name, 100)
    train = sample_users(spark.read.parquet(f"{p}/train"), pct)
    test = (sample_users(spark.read.parquet(f"{p}/test"), pct)
            .join(train.select("book_id").distinct(), "book_id", "left_semi"))
    return train, test


def top_k_excluding_seen(scored, train, k=10, score_col="score"):
    """scored: (user_id, book_id, score). Removes books already on the user's training shelf, keeps top k."""
    w = Window.partitionBy("user_id").orderBy(F.col(score_col).desc(), F.col("book_id"))
    return (scored.join(train.select("user_id", "book_id"), ["user_id", "book_id"], "left_anti")
                  .withColumn("rank", F.row_number().over(w))
                  .filter(F.col("rank") <= k)
                  .select("user_id", "book_id", "rank"))


def evaluate(recs, test, k=10):
    """recs: (user_id, book_id, rank 1..k); test: (user_id, book_id) for the eval users.
    Recall@K = hits / |T_u|;  AP@K = sum_{hit at rank r} precision@r / min(|T_u|, K); averaged over all eval users."""
    n_t = test.groupBy("user_id").agg(F.count("*").alias("n_t"))
    hits = recs.join(test, ["user_id", "book_id"]).select("user_id", "rank")
    w = Window.partitionBy("user_id").orderBy("rank")
    per_user = (hits.withColumn("prec", F.row_number().over(w) / F.col("rank"))
                    .groupBy("user_id").agg(F.count("*").alias("h"), F.sum("prec").alias("sp")))
    r = (n_t.join(per_user, "user_id", "left").fillna(0)
             .agg(F.avg(F.col("h") / F.col("n_t")).alias("recall"),
                  F.avg(F.col("sp") / F.least(F.col("n_t"), F.lit(k))).alias("map"),
                  F.count("*").alias("users"))
             .first())
    return {f"recall@{k}": round(r.recall, 5), f"map@{k}": round(r.map, 5), "eval_users": r.users}


def per_user_metrics(recs, test, k=10):
    """Recall@K and AP@K per eval user (0 for users without a hit); evaluate() is the mean of these columns."""
    n_t = test.groupBy("user_id").agg(F.count("*").alias("n_t"))
    hits = recs.join(test, ["user_id", "book_id"]).select("user_id", "rank")
    w = Window.partitionBy("user_id").orderBy("rank")
    per_user = (hits.withColumn("prec", F.row_number().over(w) / F.col("rank"))
                    .groupBy("user_id").agg(F.count("*").alias("h"), F.sum("prec").alias("sp")))
    return (n_t.join(per_user, "user_id", "left").fillna(0)
               .select("user_id", (F.col("h") / F.col("n_t")).alias("recall"),
                       (F.col("sp") / F.least(F.col("n_t"), F.lit(k))).alias("ap")))
