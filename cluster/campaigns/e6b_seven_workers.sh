#!/usr/bin/env bash
# E6b (reduced plan, 27 Nov): one 7-worker cluster, two ALS runs on the 10% sample, then delete.
#   run 1: 10 ALS blocks (same setting as the laptop and the 4-worker run, for comparison)
#   run 2: 28 ALS blocks (= number of executor cores, uses the whole cluster)
# Usage: bash cluster/campaigns/e6b_seven_workers.sh     Progress: results/logs/e6b.log
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
dp() { bash "$HERE/../dataproc.sh" "$@"; }
say() { echo "[$(date '+%m-%d %H:%M:%S')] $*"; }
CURRENT=""
down() { [ -n "$CURRENT" ] && { say "delete cluster w$CURRENT"; dp delete "$CURRENT"; CURRENT=""; }; }
trap down EXIT
trap 'say "stopped"; exit 143' INT TERM   # exit (EXIT trap deletes the cluster); do not continue with the next phase

say "create cluster w7"; CURRENT=7
dp create 7 || { say "create failed"; exit 1; }   # CURRENT stays set: a cluster left in ERROR state is deleted too
for blocks in 10 28; do
  say "  job w7: 05_als.py --pct 10 --blocks $blocks"
  if dp submit 7 05_als.py --pct 10 --blocks "$blocks" --repeat 0; then say "  ok"; else say "  FAILED"; fi
done
down
say "done"
