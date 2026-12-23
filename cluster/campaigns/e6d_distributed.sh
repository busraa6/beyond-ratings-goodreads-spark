#!/usr/bin/env bash
# E6d (28 Nov, after fixing get_spark): really distributed ALS runs on YARN.
#   2 workers: ALS 10% (8 blocks)
#   4 workers: ALS 10% (16 blocks)
#   7 workers: ALS 10% (28 blocks), ALS 25% (28 blocks), ALS 100% train only (28 blocks)
# Safety: after the first job, the metrics must show a YARN run ("dataproc-2w-..."); if the job ran in local
# mode again ("masteronly"), the campaign stops and deletes the cluster. Progress: results/logs/e6d.log
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
METRICS="$HERE/../../results/metrics.jsonl"
dp() { MAX_AGE=5h bash "$HERE/../dataproc.sh" "$@"; }
say() { echo "[$(date '+%m-%d %H:%M:%S')] $*"; }
CURRENT=""
down() { [ -n "$CURRENT" ] && { say "delete cluster w$CURRENT"; dp delete "$CURRENT"; CURRENT=""; }; }
trap down EXIT
trap 'say "stopped"; exit 143' INT TERM
up() { say "create cluster w$1"; CURRENT=$1; dp create "$1" || { say "create failed"; down; return 1; }; }
job() { local w=$1; shift; say "  job w$w: $*"; if dp submit "$w" "$@"; then say "  ok"; else say "  FAILED"; return 1; fi; }

up 2 || exit 1
job 2 05_als.py --pct 10 --blocks 8
if ! tail -2 "$METRICS" | grep -q '"master": "dataproc-2w-'; then
  say "first job did not run on YARN (see metrics/logs) -> stop"; exit 1
fi
say "verified: jobs run on YARN"
down

up 4 || exit 1
job 4 05_als.py --pct 10 --blocks 16
down

up 7 || exit 1
job 7 05_als.py --pct 10 --blocks 28
job 7 05_als.py --pct 25 --blocks 28
job 7 05_als.py --pct 100 --blocks 28 --no-scoring
down
say "done"
