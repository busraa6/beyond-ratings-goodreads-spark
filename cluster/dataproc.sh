#!/usr/bin/env bash
# Dataproc helper. One cluster per worker count, named bda-w<N>.
#   bash cluster/dataproc.sh create <workers>
#   bash cluster/dataproc.sh submit <workers> <script.py> [script args...]   (adds --parquet-root and --workers)
#   bash cluster/dataproc.sh delete <workers>
# Metric lines printed by the job are appended to results/metrics.jsonl, the full job log goes to results/logs/.
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/gcp_config.sh"   # PROJECT, REGION, BUCKET
MACHINE=${MACHINE:-n2-standard-4}  # worker type; 4 vCPU, 16 GB. Quota: 32 vCPU in total (master is always n2-standard-4)
MASTER_MACHINE=n2-standard-4
VCPU=${MACHINE##*-}                # n2-standard-8 -> 8
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGS="$HERE/../results/logs"; mkdir -p "$LOGS"

cmd=${1:?create|submit|delete}; W=${2:?workers}; shift 2
if [ "$MACHINE" = n2-standard-4 ]; then CLUSTER=bda-w${W}; else CLUSTER=bda-w${W}-${MACHINE#n2-}; fi

case "$cmd" in
create)
  start=$(date +%s)
  if [ "$W" = 0 ]; then SIZE=(--single-node); else SIZE=(--num-workers "$W" --worker-machine-type "$MACHINE" --worker-boot-disk-type pd-balanced --worker-boot-disk-size 50GB --num-worker-local-ssds 1); fi
  # Disks: the default pd-standard boot disk is very slow for shuffle; every node gets a local NVMe SSD
  # (Dataproc puts shuffle and HDFS there) and a pd-balanced boot disk (SSD quota: 500 GB per region).
  # Fixed executors (no dynamic allocation) so cached data stays in memory and runs are comparable:
  # executors of 2 cores x 5 GB, one per 2 vCPU (n2-standard-4: 2 per worker, n2-standard-8: 4 per worker).
  PROPS="spark:spark.sql.shuffle.partitions=64,spark:spark.dynamicAllocation.enabled=false"
  if [ "$W" != 0 ]; then
    PROPS="$PROPS,spark:spark.executor.instances=$((VCPU / 2 * W)),spark:spark.executor.cores=2,spark:spark.executor.memory=5g,spark:spark.driver.memory=8g"
  fi
  # --max-idle / --max-age: Google deletes the cluster by itself if we forget, so credit is never burnt idle.
  gcloud dataproc clusters create "$CLUSTER" \
    --project "$PROJECT" --region "$REGION" \
    --image-version 2.2-debian12 \
    --master-machine-type "$MASTER_MACHINE" --master-boot-disk-type pd-balanced --master-boot-disk-size 50GB --num-master-local-ssds 1 \
    "${SIZE[@]}" \
    --public-ip-address \
    --max-idle 20m --max-age "${MAX_AGE:-4h}" \
    --properties "$PROPS"
  echo "cluster_create_seconds $(( $(date +%s) - start ))"
  ;;
submit)
  script=${1:?script}; shift
  log="$LOGS/dataproc_w${W}_$(basename "$script" .py)_$(date +%m%d_%H%M%S).log"
  # The project path contains spaces; stage the Python files in a space-free temp folder first.
  STAGE=$(mktemp -d); cp "$HERE"/../src/*.py "$STAGE"/
  status=0
  gcloud dataproc jobs submit pyspark "$STAGE/$script" \
    --cluster "$CLUSTER" --region "$REGION" --project "$PROJECT" \
    --py-files "$STAGE/common.py,$STAGE/evaluation.py" \
    -- --parquet-root "$BUCKET/parquet" --workers "$W" "$@" > "$log" 2>&1 || status=$?
  rm -rf "$STAGE"
  # Only jobs that really ran on YARN get the cluster label; a job that fell back to local mode keeps a
  # "masteronly" label so it can never be mistaken for a distributed run.
  grep -E '^\{"time' "$log" | sed -e "s/\"master\": \"yarn\"/\"master\": \"dataproc-${W}w-${MACHINE}\"/" \
      -e "s/\"master\": \"local\[\*\]\"/\"master\": \"dataproc-masteronly-${MACHINE}\"/" \
    | tee -a "$HERE/../results/metrics.jsonl" || true
  exit $status
  ;;
delete)
  gcloud dataproc clusters delete "$CLUSTER" --region "$REGION" --project "$PROJECT" --quiet
  ;;
esac
