#!/usr/bin/env bash
# E6f (28 Nov): the comparisons asked for in the proposal feedback, ALS rank 32 on the 10% sample.
#   Phase A, 4 x n2-standard-4 (20 vCPU): baseline repeat, shuffle partitions 32/128, disk-only storage
#            (no caching), ALS blocks 8/32; then a second run of every new setting.
#   Phase B, 2 x n2-standard-8 (same 16 worker vCPU as A): baseline x2  -> machine type.
#   Phase C, 7 x n2-standard-4: baseline repeat.   Phase D, 2 x n2-standard-4: baseline repeat.
# Safety:
#   - only one cluster at a time (quota 32 vCPU); the script refuses to start if any cluster exists;
#   - each cluster is deleted when its phase ends, on any failure, and on Ctrl-C (also --max-idle/--max-age);
#   - every job has a 50 min limit; a failed or slow job ends its phase (cluster deleted) instead of burning credit;
#   - the first job of every phase must be a YARN run, otherwise the phase stops;
#   - two failed phases in a row stop the campaign.
# Progress: results/logs/e6f.log
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
METRICS="$HERE/../../results/metrics.jsonl"
source "$HERE/../gcp_config.sh"   # PROJECT, REGION, BUCKET
say() { echo "[$(date '+%m-%d %H:%M:%S')] $*"; }
dp() { MAX_AGE=5h bash "$HERE/../dataproc.sh" "$@"; }
CUR_W=""; CUR_M=""
down() { if [ -n "$CUR_W" ]; then say "delete cluster w$CUR_W $CUR_M"; MACHINE=$CUR_M dp delete "$CUR_W"; CUR_W=""; fi; }
trap down EXIT
trap 'say "stopped"; exit 143' INT TERM

open=$(gcloud dataproc clusters list --region "$REGION" --project "$PROJECT" --format='value(clusterName)' 2>/dev/null)
if [ -n "$open" ]; then say "clusters already exist ($open) -> not starting"; exit 1; fi

up() {  # up <workers> <machine>
  say "create cluster w$1 $2"; CUR_W=$1; CUR_M=$2
  if ! MACHINE=$2 dp create "$1"; then say "create failed"; down; return 1; fi
}
job() {  # job <script args...>; 50 min limit
  say "  job w$CUR_W $CUR_M: $*"
  if MACHINE=$CUR_M perl -e 'alarm shift; exec @ARGV' 3000 bash "$HERE/../dataproc.sh" submit "$CUR_W" "$@"; then
    say "  ok"
  else
    say "  FAILED or timed out"; return 1
  fi
}
verify() {  # the last metric lines must come from YARN on this cluster type
  if tail -2 "$METRICS" | grep -q "\"master\": \"dataproc-${CUR_W}w-${CUR_M}\""; then
    say "  verified: YARN run"
    if tail -1 "$METRICS" | grep -q exec_peak_heap_gb_max; then say "  executor memory recorded"; else say "  (no executor memory in metrics)"; fi
  else
    say "  NOT a YARN run -> stop phase"; return 1
  fi
}
FAILS=0
phase_end() {  # phase_end <ok 0/1>
  down
  if [ "$1" = 0 ]; then FAILS=0; else FAILS=$((FAILS + 1)); fi
  if [ $FAILS -ge 2 ]; then say "two phases failed in a row -> stop"; exit 1; fi
}
B="05_als.py --pct 10"

phaseA() {
  up 4 n2-standard-4 || return 1
  job $B --blocks 16 --repeat 1 && verify || return 1
  job $B --blocks 16 --shuffle-partitions 32 || return 1
  job $B --blocks 16 --shuffle-partitions 128 || return 1
  job $B --blocks 16 --storage disk || return 1
  job $B --blocks 8 || return 1
  job $B --blocks 32 || return 1
  job $B --blocks 16 --shuffle-partitions 32 --repeat 1 || return 1
  job $B --blocks 16 --shuffle-partitions 128 --repeat 1 || return 1
  job $B --blocks 16 --storage disk --repeat 1 || return 1
  job $B --blocks 8 --repeat 1 || return 1
  job $B --blocks 32 --repeat 1 || return 1
}
phaseB() {
  up 2 n2-standard-8 || return 1
  job $B --blocks 16 && verify || return 1
  job $B --blocks 16 --repeat 1 || return 1
}
phaseC() {
  up 7 n2-standard-4 || return 1
  job $B --blocks 28 --repeat 1 && verify || return 1
}
phaseD() {
  up 2 n2-standard-4 || return 1
  job $B --blocks 8 --repeat 1 && verify || return 1
}

for p in phaseA phaseB phaseC phaseD; do
  say "== $p"
  if $p; then say "== $p done"; phase_end 0; else say "== $p ended early"; phase_end 1; fi
done
left=$(gcloud dataproc clusters list --region "$REGION" --project "$PROJECT" --format='value(clusterName)' 2>/dev/null)
say "done; clusters left: ${left:-none}"
