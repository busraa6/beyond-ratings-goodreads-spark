#!/usr/bin/env bash
# E6e (28 Nov): full data on 7 workers WITH exact scoring, to compare with the laptop's 2.4 h full-data scoring.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
dp() { MAX_AGE=4h bash "$HERE/../dataproc.sh" "$@"; }
say() { echo "[$(date '+%m-%d %H:%M:%S')] $*"; }
CURRENT=""
down() { [ -n "$CURRENT" ] && { say "delete cluster w$CURRENT"; dp delete "$CURRENT"; CURRENT=""; }; }
trap down EXIT
trap 'say "stopped"; exit 143' INT TERM
say "create cluster w7"; CURRENT=7
dp create 7 || { say "create failed"; exit 1; }
say "  job w7: 05_als.py --pct 100 --blocks 28 --repeat 1"
if dp submit 7 05_als.py --pct 100 --blocks 28 --repeat 1; then say "  ok"; else say "  FAILED"; fi
down
say "done"
