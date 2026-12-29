"""Step 0 (cluster): stream the raw Goodreads files from the UCSD public mirror straight into GCS.
Runs on the Dataproc driver (no data passes through a laptop). The UCSD server is slow per connection
(~2-4 MB/s), so large files are fetched as parallel byte ranges and joined with `gsutil compose`.
The same URLs serve as the data-download instructions for the report (curl/wget works too).

Usage (via dataproc.sh): bash cluster/dataproc.sh submit 0 00_fetch_raw.py --raw-root gs://bucket/raw
"""
import argparse
import subprocess
from concurrent.futures import ThreadPoolExecutor

from common import log_metric, measure

BASE = "https://mcauleylab.ucsd.edu/public_datasets/gdrive/goodreads"
FILES = [
    "user_id_map.csv",
    "book_id_map.csv",
    "byGenre/goodreads_interactions_poetry.json.gz",
    "goodreads_interactions_dedup.json.gz",
]
PARTS = 16          # parallel connections for big files (gsutil compose accepts at most 32)
BIG = 500_000_000   # bytes

ap = argparse.ArgumentParser()
ap.add_argument("--raw-root", required=True)
ap.add_argument("--parquet-root", default=None)  # passed by dataproc.sh, unused here
ap.add_argument("--workers", type=int, default=0)
args = ap.parse_args()
root = args.raw_root.rstrip("/")


def sh(cmd):
    subprocess.run(cmd, shell=True, check=True, executable="/bin/bash")


def remote_size(url):
    out = subprocess.run(f"curl -sSfIL '{url}'", shell=True, check=True, capture_output=True, text=True).stdout
    return int([l for l in out.lower().splitlines() if l.startswith("content-length")][-1].split(":")[1])


def gcs_size(path):
    return int(subprocess.run(["gsutil", "du", path], capture_output=True, text=True, check=True).stdout.split()[0])


for f in FILES:
    url, name = f"{BASE}/{f}", f.split("/")[-1]
    dst = f"{root}/{name}"
    size = remote_size(url)
    with measure("fetch_raw", file=name, bytes=size, workers=args.workers,
                 connections=PARTS if size > BIG else 1):
        if size <= BIG:
            sh(f"set -o pipefail; curl -sSfL '{url}' | gsutil -q cp - '{dst}'")
        else:
            step = -(-size // PARTS)
            ranges = [(i, i * step, min(size, (i + 1) * step) - 1) for i in range(PARTS)]
            part = lambda i: f"{root}/_parts/{name}.{i:02d}"

            def fetch(r):
                i, a, b = r
                for attempt in range(3):  # retry a dropped connection
                    try:
                        sh(f"set -o pipefail; curl -sSfL -r {a}-{b} '{url}' | gsutil -q cp - '{part(i)}'")
                        if gcs_size(part(i)) == b - a + 1:
                            return
                    except subprocess.CalledProcessError:
                        pass
                raise RuntimeError(f"part {i} failed")

            with ThreadPoolExecutor(PARTS) as ex:
                list(ex.map(fetch, ranges))
            sh(f"gsutil -q compose {' '.join(part(i) for i, _, _ in ranges)} '{dst}'")
            sh(f"gsutil -q -m rm '{root}/_parts/{name}.*'")
    got = gcs_size(dst)
    log_metric("fetch_raw_size", file=name, bytes=got, expected=size, ok=got == size)
    if got != size:
        raise RuntimeError(f"{name}: size mismatch {got} != {size}")
