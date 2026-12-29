#!/usr/bin/env bash
# One-time setup of a new Google Cloud project for the Dataproc runs (run from WSL/Linux/Mac after `gcloud auth login`).
#   1. enables the Dataproc, Compute Engine and Cloud Storage APIs
#   2. creates the bucket (same region as the clusters, no public access)
#   3. lets the clusters' default service account run Dataproc jobs and use the bucket
#   4. prints the quotas that limit the cluster size (CPUs, N2 CPUs, IP addresses, SSD)
# Usage: bash cluster/gcp_setup.sh          (PROJECT / REGION / BUCKET come from cluster/gcp_config.sh)
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/gcp_config.sh"

echo "== project $PROJECT, region $REGION, bucket $BUCKET"
gcloud config set project "$PROJECT" >/dev/null

echo "== enabling APIs (takes a minute the first time)"
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com --project "$PROJECT"

echo "== bucket"
if gcloud storage buckets describe "$BUCKET" --project "$PROJECT" >/dev/null 2>&1; then
  echo "bucket exists"
else
  gcloud storage buckets create "$BUCKET" --project "$PROJECT" --location "$REGION" \
    --uniform-bucket-level-access --public-access-prevention
fi

echo "== permissions for the clusters' service account"
NUM=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
SA="${NUM}-compute@developer.gserviceaccount.com"
gcloud projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$SA" --role roles/dataproc.worker \
  --condition=None --quiet >/dev/null
gcloud storage buckets add-iam-policy-binding "$BUCKET" --member "serviceAccount:$SA" --role roles/storage.objectAdmin \
  --quiet >/dev/null
echo "$SA: dataproc.worker (project), storage.objectAdmin ($BUCKET)"

echo "== quotas in $REGION (a 7-worker cluster of n2-standard-4 needs 32 CPUs, 32 N2 CPUs, 8 IP addresses)"
gcloud compute regions describe "$REGION" --project "$PROJECT" --flatten=quotas \
  --format="table(quotas.metric,quotas.limit,quotas.usage)" | grep -E "METRIC|^CPUS |^N2_CPUS|IN_USE_ADDRESSES|SSD_TOTAL_GB|LOCAL_SSD" || true
echo "== global CPU quota"
gcloud compute project-info describe --project "$PROJECT" --flatten=quotas \
  --format="table(quotas.metric,quotas.limit,quotas.usage)" | grep -E "METRIC|CPUS_ALL_REGIONS" || true
echo "done"
