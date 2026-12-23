#!/usr/bin/env bash
# E6 campaign: everything we want from the GCP credit before it expires (~30 Nov), in one run.
# Each cluster is created once, runs a batch of jobs, and is deleted right after (also on error / Ctrl-C).
# A failed job is logged and the campaign continues. Progress: results/logs/e6_campaign.log
#
#   Phase 0, 1 node    : fetch raw data from UCSD -> GCS (parallel ranges)
#   Phase 1, 4 workers : poetry smoke test; full gzip->Parquet on the cluster
#                        (E1 cluster vs local); 10% split + popularity; ALS 10% x3 (blocks 10); ALS blocks 16
#   Phase 2, 2 workers : ALS 10% x3 (blocks 10); ALS blocks 8
#   Phase 3, 7 workers : ALS 10% x3 (blocks 10); ALS blocks 28; 25% split + ALS 25% (blocks 28) for the final report
#
# Usage: bash cluster/campaigns/e6_campaign.sh [phase ...]     e.g. bash cluster/campaigns/e6_campaign.sh 1 2 3
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
dp() { bash "$HERE/../dataproc.sh" "$@"; }   # quoted: the project path contains spaces
source "$HERE/../gcp_config.sh"   # PROJECT, REGION, BUCKET
RAW=$BUCKET/raw
CURRENT=""

say() { echo "[$(date '+%m-%d %H:%M:%S')] $*"; }
job() {  # job <workers> <script> args...  (never aborts the campaign)
  say "  job w$1: ${*:2}"
  if dp submit "$@"; then say "  ok"; else say "  FAILED (see results/logs/dataproc_w$1_*)"; return 1; fi
}
up() { CURRENT=$1; say "create cluster w$1"; dp create "$1" || { say "create failed"; CURRENT=""; return 1; }; }
down() { [ -n "$CURRENT" ] && { say "delete cluster w$CURRENT"; dp delete "$CURRENT"; CURRENT=""; }; }
trap down EXIT
trap 'say "stopped"; exit 143' INT TERM   # exit (EXIT trap deletes the cluster); do not continue with the next phase

als_set() {  # als_set <workers> <tuned_blocks>
  for r in 0 1 2; do job "$1" 05_als.py --pct 10 --blocks 10 --repeat "$r" || true; done
  job "$1" 05_als.py --pct 10 --blocks "$2" || true
}

have() { gcloud storage ls "$1" >/dev/null 2>&1; }   # does a GCS object exist?
PQ=$BUCKET/parquet

phase0() {  # single cheap node: download raw data from UCSD (slow server, ~I/O bound)
  have "$RAW/goodreads_interactions_dedup.json.gz" && { say "raw data already in GCS, skip"; return; }
  up 0 || return
  job 0 00_fetch_raw.py --raw-root "$RAW"
  down
}
phase1() {
  have "$RAW/goodreads_interactions_dedup.json.gz" || { say "no raw data in GCS, skip phase 1"; return; }
  up 4 || return
  # Data must exist before anything else: stop the phase (and delete the cluster) if these fail.
  if ! have "$PQ/interactions/_SUCCESS"; then   # conversion + split already done once: do not repeat
    job 4 01_convert_to_parquet.py --raw-root "$RAW" --input goodreads_interactions_poetry.json.gz --name poetry --partitions 16 || { down; return; }
    job 4 01_convert_to_parquet.py --raw-root "$RAW" || { down; return; }
  fi
  have "$PQ/splits/interactions_p10/test/_SUCCESS" || job 4 04_split_and_popularity.py --pct 10 || { down; return; }
  als_set 4 16
  down
}
phase2() {
  have "$PQ/splits/interactions_p10/test/_SUCCESS" || { say "no 10% split in GCS, skip phase 2"; return; }
  up 2 || return; als_set 2 8; down
}
phase3() {
  have "$PQ/splits/interactions_p10/test/_SUCCESS" || { say "no 10% split in GCS, skip phase 3"; return; }
  up 7 || return
  als_set 7 28
  job 7 04_split_and_popularity.py --pct 25 && job 7 05_als.py --pct 25 --blocks 28
  down
}

for p in "${@:-0 1 2 3}"; do say "=== phase $p"; "phase$p"; done
say "campaign finished"
