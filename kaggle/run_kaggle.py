"""Runs project scripts on a Kaggle CPU notebook (4 vCPU, ~30 GB RAM, 12 h limit).

Needs the private datasets in kernel-metadata.json: data splits, code, and spark-wheels (offline PySpark install,
since busraas6 has no Internet in notebooks).
Pick a PROFILE below; kaggle/push.sh <profile> pushes it as its own notebook.
Results: Output tab of the notebook, or  kaggle kernels output <owner>/<kernel-slug> -p <folder>
Project runs go to the second account busraas6 (the datasets are owned by busraa6 and shared with it):
  KAGGLE_API_TOKEN=$(cat ~/.kaggle2/access_token) kaggle kernels push
metrics go to results/metrics_kaggle.jsonl, one JSON line per run as in metrics.jsonl.
"""
import glob
import os
import shutil
import subprocess
import sys
import time

# Which job list to run; kaggle/push.sh sets this per notebook (one notebook per profile).
PROFILE = "full"

# Full-data settings: more shuffle partitions keep each task small enough for the heap.
BIG = {"SPARK_SHUFFLE_PARTITIONS": "128", "SPARK_DRIVER_MEM": "22g"}
FAST = ["--rank", "32", "--alpha", "10", "--methods", "broadcast,popular", "--catalog-sizes", "20000"]
# The graph is built on the driver in Python (scipy), so the JVM gets less of the 30 GB than in BIG.
GRAPH_BIG = {"SPARK_SHUFFLE_PARTITIONS": "128", "SPARK_DRIVER_MEM": "16g"}
EXACT3 = ["--rank", "32", "--alpha", "10", "--methods", "broadcast,popular,bounded", "--catalog-sizes", "20000"]
# Best graph setting of the "graph2" validation search (MAP@10 0.0210 on the 10% validation period).
GRAPH2_BEST = ('{"alpha": 0.35, "beta": 0.5, "history": 50, "neighbours": 400, "catalog_size": 30000, '
               '"decay": 15.0, "start": "all"}')

# Each job is the argument list of one script, or (argument list, extra environment variables); jobs run one
# after another and a failure does not stop the rest.
PROFILES = {
    # Done (busraa6/beyond-ratings-tune-p10, results/metrics_kaggle.jsonl):
    #   06_tune_als.py --pct 10 --ranks 16,32,64 --alphas 1,5,10,40
    # Done (busraas6/beyond-ratings-scoring-p10 v2/v3): spark, broadcast and popular scoring on the 10% split for
    #   rank 64 alpha 1 and rank 32 alpha 10.
    # Done (busraas6/beyond-ratings-full v1): the full data on one 4-core machine, rank 32, alpha 10.
    "full": [
        (["10_fast_scoring.py", "--pct", "100", "--rank", "32", "--alpha", "10", "--methods", "broadcast,popular",
          "--catalog-sizes", "20000,50000"], BIG),
    ],
    # Significance ALS vs popularity, coverage of the popular list, ALS + popularity mix.
    # The mix weight is picked on the 10% validation period, then used once on the 10% and full test sets.
    "analysis": [
        ["11_analysis.py", "--pct", "10", "--mode", "validation"],
        ["11_analysis.py", "--pct", "10", "--mode", "test", "--lambda-from-validation"],
        (["11_analysis.py", "--pct", "100", "--mode", "test", "--lambda-from-validation"], BIG),
    ],
    # Data-size curve, 3 runs per size, sizes interleaved so a cut-off run still covers all sizes.
    # Same settings as the full-data run (BIG), so the 100% point is "full" + "repeats". 50% is derived from 100%.
    "curve": [(["10_fast_scoring.py", "--pct", str(p), *FAST, "--repeat", str(r), "--tag", "curve"], BIG)
              for r in range(3) for p in (10, 25, 50)],
    # Two more full-data runs (repeat 0 is the "full" run above).
    "repeats": [(["10_fast_scoring.py", "--pct", "100", *FAST, "--repeat", str(r), "--tag", "repeats"], BIG)
                for r in (1, 2)],
    # The exact "bounded" method next to broadcast and popular, in one session that runs
    # alone (no other notebook at the same time), with the CPU model recorded.
    "bound": [(["10_fast_scoring.py", "--pct", str(p), *EXACT3, "--repeat", "3", "--tag", "solo"], BIG)
              for p in (10, 100)],
    # The same 10% job on 1, 2 and 4 cores (start after "bound" has finished).
    # Then, after the timed jobs: the same analysis for the tuned setting rank 64, alpha 1;
    # its lambda is picked on validation inside this notebook.
    "cores": [(["10_fast_scoring.py", "--pct", "10", *EXACT3, "--tag", "cores"],
               dict(BIG, SPARK_MASTER=f"local[{n}]")) for n in (1, 2, 4)] + [
        ["11_analysis.py", "--pct", "10", "--mode", "validation", "--rank", "64", "--alpha", "1"],
        ["11_analysis.py", "--pct", "10", "--mode", "test", "--rank", "64", "--alpha", "1", "--lambda-from-validation"],
    ],
    # Graph method, after the 10% pilot: a wider validation search at 10% (alpha x beta, then
    # neighbours, history, recency decay, catalog size, walk start), the chosen setting on the 10% and full test
    # sets (the full one timed stage by stage), then the paired comparison with ALS, popularity and the mix plus
    # a graph + ALS fusion on the full data, and example users for the report.
    # Run alone: the full-data graph run is a timing measurement.
    "graph": [
        ["14_graph.py", "--pct", "10", "--mode", "validation"],
        ["14_graph.py", "--pct", "10", "--mode", "test", "--from-validation"],
        (["14_graph.py", "--pct", "100", "--mode", "test", "--from-validation"], GRAPH_BIG),
        ["11_analysis.py", "--pct", "10", "--mode", "validation", "--graph-from-validation"],
        (["11_analysis.py", "--pct", "100", "--mode", "test", "--lambda-from-validation", "--graph-from-validation",
          "--examples", "5"], BIG),    # ALS on the full data needs the bigger JVM (peak 24 GB)
    ],
    # Graph round 2 (after "graph" and "cores"): round 1 picked alpha 0.5 and history 50, both at the edge of the
    # grid, so search around them (the round-1 best is in this grid, so this notebook's best is never worse), test
    # the best once more on 10% and the full data (a second full timing), then the series check (15_series.py:
    # how much of the graph's gain is "next book of a series", a series rule, graph + series fusion).
    "graph2": [
        ["14_graph.py", "--pct", "10", "--mode", "validation", "--alphas", "0.25,0.35,0.5", "--betas", "0.5,0.6,0.7",
         "--history", "50", "--neighbours", "200", "--decay", "30", "--start", "all",
         "--search", "history=20,30,75;decay=15,60;neighbours=400;catalog_size=10000,30000"],
        ["14_graph.py", "--pct", "10", "--mode", "test", "--from-validation"],
        (["14_graph.py", "--pct", "100", "--mode", "test", "--from-validation"], GRAPH_BIG),
        ["15_series.py", "--pct", "10", "--mode", "validation"],
        ["15_series.py", "--pct", "10", "--mode", "test", "--lambda-from-validation"],
        (["15_series.py", "--pct", "100", "--mode", "test", "--lambda-from-validation"], GRAPH_BIG),
    ],
    # The series steps of "graph2" again: there they stopped at once because Kaggle had unpacked book_series.csv.gz
    # to book_series.csv. A new notebook starts with an empty metrics file, so the graph2 best setting is given.
    "series": [
        ["15_series.py", "--pct", "10", "--mode", "validation", "--graph-config", GRAPH2_BEST],
        ["15_series.py", "--pct", "10", "--mode", "test", "--lambda-from-validation", "--graph-config", GRAPH2_BEST],
        (["15_series.py", "--pct", "100", "--mode", "test", "--lambda-from-validation", "--graph-config", GRAPH2_BEST],
         GRAPH_BIG),
    ],
    # Explained examples: the final graph setting on the full data, explained for real test users (which recent books
    # led to each hit, and how many co-readers connect them). Not a timing run.
    "explain": [
        (["16_explain.py", "--pct", "100", "--graph-config", GRAPH2_BEST], GRAPH_BIG),
    ],
    # Comparisons inside one session, so every number in a row comes from the same machine:
    #   same10, same25: our three methods and Spark's built-in scoring on the same trained model (Spark last: it fills
    #   the JVM heap, and the Python workers of a later method then run out of memory);
    #   same100: ALS training + bounded scoring next to the final graph setting, on the full data.
    **{f"same{p}": [(["10_fast_scoring.py", "--pct", str(p), "--rank", "32", "--alpha", "10", "--methods",
                      "broadcast,popular,bounded,spark", "--catalog-sizes", "20000", "--tag", "same"], BIG)]
       for p in (10, 25)},
    "same100": [
        (["10_fast_scoring.py", "--pct", "100", "--rank", "32", "--alpha", "10", "--methods", "bounded",
          "--catalog-sizes", "20000", "--tag", "same"], BIG),
        (["14_graph.py", "--pct", "100", "--mode", "test", "--alphas", "0.35", "--betas", "0.5", "--history", "50",
          "--neighbours", "400", "--catalog-size", "30000", "--decay", "15", "--start", "all"], GRAPH_BIG),
    ],
    # The same for chosen users of "explain" whose books are well known: every top-10 book with
    # its paths and co-reader counts.
    "explain2": [
        (["16_explain.py", "--pct", "100", "--graph-config", GRAPH2_BEST,
          "--users", "834794,149461,313281,342490,292802,866663"], GRAPH_BIG),
    ],
}
JOBS = PROFILES[PROFILE]

WORK = "/kaggle/working"
sh = lambda cmd: subprocess.run(cmd, shell=True, check=True)

# 1. Java + PySpark (same Spark version as the laptop and Dataproc 2.2).
#    Without Internet (account not phone-verified) pip installs from the dataset busraas6/spark-wheels.
wheels = glob.glob("/kaggle/input/**/pyspark-3.5.5-*.whl", recursive=True)
if wheels:
    sh(f"{sys.executable} -m pip install -q --no-index --find-links {os.path.dirname(wheels[0])} pyspark==3.5.5")
else:
    sh(f"{sys.executable} -m pip install -q pyspark==3.5.5")
try:
    import psutil  # noqa: F401  (RAM monitor; preinstalled on Kaggle)
except ImportError:
    subprocess.run(f"{sys.executable} -m pip install -q psutil", shell=True)
if not shutil.which("java"):
    sh("apt-get update -qq && apt-get install -y -qq openjdk-17-jre-headless > /dev/null")
sh("java -version 2>&1 | head -1")
# Kaggle does not say which CPU a session gets, and the same job ran 1.9x slower in some sessions: record it.
cpu = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "unknown")
print(f"cpu: {cpu}, cores: {os.cpu_count()}", flush=True)
subprocess.run("free -g | head -2", shell=True)

# 2. Code and data. Kaggle mounts datasets read-only under /kaggle/input; Spark needs a writable parquet
#    root for ALS checkpoints, so the root is /tmp/pq with splits/ linked to the dataset.
#    The folders were uploaded as src.zip / splits.zip; Kaggle normally unpacks them, if not we do.
for z in glob.glob("/kaggle/input/**/src.zip", recursive=True) + glob.glob("/kaggle/input/**/splits.zip",
                                                                          recursive=True):
    sh(f"unzip -q -o {z} -d /tmp/unzipped")
find = lambda pat: (glob.glob(f"/kaggle/input/**/{pat}", recursive=True)
                    + glob.glob(f"/tmp/unzipped/**/{pat}", recursive=True))
src = [d for d in find("common.py") if os.path.exists(os.path.join(os.path.dirname(d), "06_tune_als.py"))]
assert src, "code dataset not found"
shutil.copytree(os.path.dirname(src[0]), f"{WORK}/src", dirs_exist_ok=True)
# Splits can come from several datasets (samples in one, the full split in another), and Kaggle may drop the
# top "splits/" folder when unpacking, so every <name>_p<pct> folder with a train/ inside is linked here.
os.makedirs("/tmp/pq/splits", exist_ok=True)
for train_dir in find("*_p*/train"):
    split = os.path.dirname(train_dir)
    link = f"/tmp/pq/splits/{os.path.basename(split)}"
    if not os.path.exists(link):
        os.symlink(split, link)
        print("split:", link, "->", split, flush=True)
assert os.listdir("/tmp/pq/splits"), "no data splits found"

# 18g JVM leaves room for the Python workers of 10_fast_scoring.py (numpy runs outside the JVM heap).
env = dict(os.environ, SPARK_MASTER="local[*]", SPARK_DRIVER_MEM="18g", SPARK_SHUFFLE_PARTITIONS="32",
           METRICS_FILE="metrics_kaggle.jsonl", GOODREADS_DATA="/tmp", CPU_MODEL=cpu)
os.makedirs(f"{WORK}/results", exist_ok=True)

# 3. Jobs. A job is an argument list, or (argument list, extra environment variables).
for job in JOBS:
    args, extra = job if isinstance(job, tuple) else (job, {})
    cmd = [sys.executable, f"{WORK}/src/{args[0]}", *args[1:], "--parquet-root", "/tmp/pq"]
    print(f"\n=== [{PROFILE}] " + " ".join(cmd), extra or "", flush=True)
    t0 = time.time()
    rc = subprocess.run(cmd, env=dict(env, **extra), cwd=WORK).returncode
    print(f"=== exit {rc} after {time.time() - t0:.0f} s", flush=True)

shutil.rmtree("/tmp/pq/_checkpoints", ignore_errors=True)
