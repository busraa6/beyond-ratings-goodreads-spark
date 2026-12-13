"""Runs project scripts on a Kaggle CPU notebook (4 vCPU, ~30 GB RAM, 12 h limit).

Needs the two private datasets attached (see kernel-metadata.json) and Internet on (pip/apt).
Edit JOBS below, then from the folder with this file:  kaggle kernels push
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

# Each job is the argument list of one script; jobs run one after another, a failure does not stop the rest.
JOBS = [
    # Done (busraa6/beyond-ratings-tune-p10, results/metrics_kaggle.jsonl):
    # ["06_tune_als.py", "--pct", "10", "--ranks", "16,32,64", "--alphas", "1,5,10,40", "--skip-done"],
    # Scoring methods on the same model: best tuned setting, then the setting of the Dataproc scaling runs.
    # The spark method already ran for both (busraas6/beyond-ratings-scoring-p10 v2: 2253 s and 1884 s);
    # ALS uses seed 42, so the retrained models are the same and recall can be compared directly.
    ["10_fast_scoring.py", "--pct", "10", "--rank", "64", "--alpha", "1", "--methods", "broadcast,popular"],
    ["10_fast_scoring.py", "--pct", "10", "--rank", "32", "--alpha", "10", "--methods", "broadcast,popular"],
]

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

# 2. Code and data. Kaggle mounts datasets read-only under /kaggle/input; Spark needs a writable parquet
#    root for ALS checkpoints, so the root is /tmp/pq with splits/ linked to the dataset.
#    The folders were uploaded as src.zip / splits.zip; Kaggle normally unpacks them, if not we do.
for z in glob.glob("/kaggle/input/**/src.zip", recursive=True) + glob.glob("/kaggle/input/**/splits.zip",
                                                                          recursive=True):
    sh(f"unzip -q -o {z} -d /tmp/unzipped")
find = lambda pat: (glob.glob(f"/kaggle/input/**/{pat}", recursive=True)
                    + glob.glob(f"/tmp/unzipped/**/{pat}", recursive=True))
src = [p for p in find("common.py") if os.path.exists(os.path.join(os.path.dirname(p), "06_tune_als.py"))]
splits = find("interactions_p10/train")  # Kaggle may drop the top "splits/" folder when unpacking
assert src and splits, f"datasets not found: src={src} splits={splits}"
shutil.copytree(os.path.dirname(src[0]), f"{WORK}/src", dirs_exist_ok=True)
os.makedirs("/tmp/pq", exist_ok=True)
if not os.path.exists("/tmp/pq/splits"):
    os.symlink(os.path.dirname(os.path.dirname(splits[0])), "/tmp/pq/splits")
print("code:", os.path.dirname(src[0]), " splits:", os.readlink("/tmp/pq/splits"), flush=True)

# 18g JVM leaves room for the Python workers of 10_fast_scoring.py (numpy runs outside the JVM heap).
env = dict(os.environ, SPARK_MASTER="local[*]", SPARK_DRIVER_MEM="18g", SPARK_SHUFFLE_PARTITIONS="32",
           METRICS_FILE="metrics_kaggle.jsonl", GOODREADS_DATA="/tmp")
os.makedirs(f"{WORK}/results", exist_ok=True)

# 3. Jobs.
for job in JOBS:
    cmd = [sys.executable, f"{WORK}/src/{job[0]}", *job[1:], "--parquet-root", "/tmp/pq"]
    print("\n=== " + " ".join(cmd), flush=True)
    t0 = time.time()
    rc = subprocess.run(cmd, env=env, cwd=WORK).returncode
    print(f"=== exit {rc} after {time.time() - t0:.0f} s", flush=True)

shutil.rmtree("/tmp/pq/_checkpoints", ignore_errors=True)
