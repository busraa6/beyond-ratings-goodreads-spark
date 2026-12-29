"""Step 1: gzip JSON interactions -> column-pruned Parquet partitioned by year of date_added.

- Explicit schema: avoids a second full pass over the gzip file for schema inference.
- review_text_incomplete is reduced to a boolean (is_reviewed) and the text dropped.
- Text ids are mapped to the dataset's integer ids (needed by Spark ALS) with broadcast joins.

Usage: python src/01_convert_to_parquet.py [--input FILE] [--name NAME] [--partitions N]
"""
import argparse

from pyspark.sql import functions as F, types as T

from common import RAW, get_spark, log_metric, measure, parse_goodreads_ts, pq, set_parquet_root

SCHEMA = T.StructType([
    T.StructField("user_id", T.StringType()),
    T.StructField("book_id", T.StringType()),
    T.StructField("review_id", T.StringType()),
    T.StructField("is_read", T.BooleanType()),
    T.StructField("rating", T.IntegerType()),
    T.StructField("review_text_incomplete", T.StringType()),
    T.StructField("date_added", T.StringType()),
    T.StructField("date_updated", T.StringType()),
    T.StructField("read_at", T.StringType()),
    T.StructField("started_at", T.StringType()),
])

ap = argparse.ArgumentParser()
ap.add_argument("--input", default="goodreads_interactions_dedup.json.gz")
ap.add_argument("--name", default="interactions")
ap.add_argument("--partitions", type=int, default=64)
ap.add_argument("--raw-root", default=str(RAW), help="local folder or gs://bucket/raw")
ap.add_argument("--parquet-root", default=None, help="e.g. gs://bucket/parquet on Dataproc")
ap.add_argument("--workers", type=int, default=0)
args = ap.parse_args()
set_parquet_root(args.parquet_root)
raw_path = lambda f: f"{args.raw_root.rstrip('/')}/{f}"

spark = get_spark("convert")
out = pq(args.name)

users = spark.read.csv(raw_path("user_id_map.csv"), header=True, inferSchema=True) \
    .select(F.col("user_id").alias("user_str"), F.col("user_id_csv").cast("int").alias("user_id"))
books = spark.read.csv(raw_path("book_id_map.csv"), header=True, inferSchema=True) \
    .select(F.col("book_id").cast("string").alias("book_str"), F.col("book_id_csv").cast("int").alias("book_id"))

raw = spark.read.schema(SCHEMA).json(raw_path(args.input))
print("input partitions (gzip is not splittable):", raw.rdd.getNumPartitions(), flush=True)

df = (
    raw.select(
        F.col("user_id").alias("user_str"),
        F.col("book_id").alias("book_str"),
        "is_read",
        "rating",
        (F.coalesce(F.length("review_text_incomplete"), F.lit(0)) > 0).alias("is_reviewed"),
        parse_goodreads_ts("date_added").alias("date_added"),
        parse_goodreads_ts("date_updated").alias("date_updated"),
        parse_goodreads_ts("read_at").alias("read_at"),
    )
    .join(F.broadcast(users), "user_str")
    .join(F.broadcast(books), "book_str")
    .drop("user_str", "book_str")
    .withColumn("year", F.year("date_added"))
)

with measure("convert_gzip_to_parquet", input=args.input, partitions=args.partitions, workers=args.workers):
    df.repartition(args.partitions).write.mode("overwrite").partitionBy("year").parquet(out)

def size_bytes(path):  # works for local paths and gs:// through Hadoop's FileSystem API
    jvm = spark._jvm
    hp = jvm.org.apache.hadoop.fs.Path(path)
    return hp.getFileSystem(spark._jsc.hadoopConfiguration()).getContentSummary(hp).getLength()


size_gb = size_bytes(out) / 1e9
in_gb = size_bytes(raw_path(args.input)) / 1e9
n = spark.read.parquet(out).count()
print(f"rows={n:,}  input={in_gb:.2f} GB  parquet={size_gb:.2f} GB", flush=True)
log_metric("convert_summary", workers=args.workers, input=args.input, rows=n, input_gb=round(in_gb, 2), parquet_gb=round(size_gb, 2))
spark.stop()
