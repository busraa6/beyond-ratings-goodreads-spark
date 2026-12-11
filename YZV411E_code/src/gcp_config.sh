# Google Cloud settings shared by dataproc.sh, gcp_setup.sh and the e6*.sh campaigns.
# For a new project, change these three lines only (or export GCP_PROJECT / GCP_BUCKET / GCP_REGION).
# The old project (credits ended 30 Nov 2026) was project-f2268a84-fe63-4000-bae with gs://bda-goodreads-114106634574.
PROJECT=${GCP_PROJECT:-CHANGE-ME-project-id}
REGION=${GCP_REGION:-europe-west1}
BUCKET=${GCP_BUCKET:-gs://CHANGE-ME-bucket-name}

if [[ "$PROJECT" == CHANGE-ME* || "$BUCKET" == gs://CHANGE-ME* ]]; then
  echo "Set PROJECT and BUCKET in src/gcp_config.sh first." >&2
  exit 1
fi
