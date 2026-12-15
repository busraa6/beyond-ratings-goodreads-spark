"""Shared paths, Spark session builder, timing and RAM measurement."""
import json
import os
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

try:
    import psutil
except ImportError:  # not needed on the cluster
    psutil = None
from pyspark.sql import SparkSession, functions as F

PROJECT = Path(__file__).resolve().parents[1]
# Raw data folder: set GOODREADS_DATA to use another folder (e.g. on a teammate's computer).
RAW = Path(os.environ.get("GOODREADS_DATA", PROJECT.parent / "Project Proposal" / "data"))
# Parquet root: a local folder, or gs://... on Dataproc (pass --parquet-root gs://bucket/parquet).
PARQUET = str(RAW / "parquet")
RESULTS = PROJECT / "results"
RESULTS.mkdir(exist_ok=True)


def set_parquet_root(root):
    global PARQUET
    if root:
        PARQUET = root.rstrip("/")


def pq(*parts):
    return "/".join([PARQUET, *parts])


def get_spark(app, driver_mem="14g", shuffle_partitions=64, master="local[*]"):
    # spark-submit (e.g. a Dataproc job) starts the JVM first and passes its gateway to Python through
    # PYSPARK_GATEWAY_PORT. Then the master (YARN) and memory come from the cluster and must not be overridden.
    # (Reading SparkConf() here does not work: before the JVM exists it does not see the spark-submit settings,
    #  which made our first cluster jobs silently run in local mode on the master node.)
    submitted = "PYSPARK_GATEWAY_PORT" in os.environ
    builder = SparkSession.builder.appName(app)
    if not submitted:
        # Local run. Environment overrides, e.g. SPARK_MASTER=local[2] SPARK_DRIVER_MEM=3g for small tests.
        builder = (builder.master(os.environ.get("SPARK_MASTER", master))
                   .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEM", driver_mem))
                   .config("spark.sql.shuffle.partitions",
                           int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", shuffle_partitions))))
    spark = (
        builder
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # Some user-entered read_at dates are before 1900; store timestamps as-is (Spark 3 calendar).
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )
    sc = spark.sparkContext
    # Record where Spark really runs; log_metric() writes this into every metric line.
    os.environ["SPARK_MASTER_ACTUAL"] = sc.master
    print(f"spark master: {sc.master}, default parallelism: {sc.defaultParallelism}", flush=True)
    return spark


def executor_peak_memory(spark, wait_s=12):
    """Peak JVM heap of the Spark executors so far (GB), read from Spark's own executor metrics.

    On a cluster the RAM monitor below only sees the driver; this reports the executors' memory.
    Metrics arrive with executor heartbeats (every 10 s), so we wait one heartbeat first.
    Never fails the job: returns {} if the metrics are not available.
    """
    try:
        time.sleep(wait_s)
        store = spark.sparkContext._jsc.sc().statusStore()
        it = store.executorList(False).iterator()
        heaps, execs = [], []
        while it.hasNext():
            e = it.next()
            if e.id() == "driver" and not spark.sparkContext.master.startswith("local"):
                continue
            pm = e.peakMemoryMetrics()
            if pm.isDefined():
                heaps.append(pm.get().getMetricValue("JVMHeapMemory"))
                execs.append(pm.get().getMetricValue("OnHeapExecutionMemory"))
        if not heaps:
            return {}
        return {"executors_measured": len(heaps),
                "exec_peak_heap_gb_max": round(max(heaps) / 1e9, 2),
                "exec_peak_heap_gb_sum": round(sum(heaps) / 1e9, 2),
                "exec_peak_execution_mem_gb_max": round(max(execs) / 1e9, 2)}
    except Exception as ex:  # metrics are a bonus, never break a run for them
        print(f"executor metrics not available: {ex}", flush=True)
        return {}


def parse_goodreads_ts(col):
    """'Tue Oct 17 09:40:11 -0700 2017' -> timestamp. Spark 3 cannot parse 'EEE', so drop the weekday."""
    return F.to_timestamp(F.expr(f"nullif(substring({col}, 5), '')"), "MMM dd HH:mm:ss Z yyyy")


class RamMonitor:
    """Samples RSS of this Python process plus its children (the Spark JVM) and keeps the peak."""

    def __init__(self, interval=0.5):
        self.interval, self.peak, self._stop = interval, 0, threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _rss(self):
        if psutil is None:
            return 0
        p = psutil.Process(os.getpid())
        total = p.memory_info().rss
        for c in p.children(recursive=True):
            try:
                total += c.memory_info().rss
            except psutil.Error:
                pass
        return total

    def _run(self):
        while not self._stop.is_set():
            self.peak = max(self.peak, self._rss())
            time.sleep(self.interval)

    def __enter__(self):
        self.peak = self._rss()
        self._t.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._t.join()


def log_metric(experiment, **fields):
    rec = {"time": datetime.now().isoformat(timespec="seconds"), "experiment": experiment,
           "master": os.environ.get("SPARK_MASTER_ACTUAL", os.environ.get("SPARK_MASTER", "local[*]")), **fields}
    if os.environ.get("CPU_MODEL"):  # set by kaggle/run_kaggle.py
        rec["cpu"] = os.environ["CPU_MODEL"]
    with open(RESULTS / os.environ.get("METRICS_FILE", "metrics.jsonl"), "a") as f:
        f.write(json.dumps(rec) + "\n")
    print(json.dumps(rec), flush=True)


@contextmanager
def measure(experiment, **fields):
    """Times a block and records wall time and peak RAM (GB) to results/metrics.jsonl."""
    with RamMonitor() as ram:
        t0 = time.perf_counter()
        extra = {}
        yield extra
        secs = time.perf_counter() - t0
    post = extra.pop("_post", None)  # extra measurements taken after the clock stopped (not timed)
    if post:
        extra.update(post())
    log_metric(experiment, seconds=round(secs, 2), peak_ram_gb=round(ram.peak / 1e9, 2), **fields, **extra)
