#!/usr/bin/env bash
# E6c (night of 27-28 Nov): where does the cluster overtake the laptop? One 7-worker cluster:
#   25% split + ALS (28 blocks), then 100% split + ALS training only (28 blocks). Cluster deleted at the end (or on stop).
# Max cluster age 6h (Google deletes it after that in any case). Progress: results/logs/e6c.log
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
dp() { MAX_AGE=6h bash "$HERE/../dataproc.sh" "$@"; }
say() { echo "[$(date '+%m-%d %H:%M:%S')] $*"; }
CURRENT=""
down() { [ -n "$CURRENT" ] && { say "delete cluster w$CURRENT"; dp delete "$CURRENT"; CURRENT=""; }; }
trap down EXIT
trap 'say "stopped"; exit 143' INT TERM
job() { say "  job w7: ${*:1}"; if dp submit 7 "$@"; then say "  ok"; else say "  FAILED"; return 1; fi; }

say "create cluster w7"; CURRENT=7
dp create 7 || { say "create failed"; exit 1; }
job 04_split_and_popularity.py --pct 25 && job 05_als.py --pct 25 --blocks 28
# Full data: training only. Exact scoring of all users would take hours on this cluster (that is the LSH part).
job 04_split_and_popularity.py --pct 100 && job 05_als.py --pct 100 --blocks 28 --no-scoring
down
say "done"
