# Google Cloud settings shared by dataproc.sh, gcp_setup.sh and the e6*.sh campaigns.
# For a new project, change these three lines only (or export GCP_PROJECT / GCP_BUCKET / GCP_REGION).
PROJECT=${GCP_PROJECT:-CHANGE-ME}
REGION=${GCP_REGION:-europe-west1}
BUCKET=${GCP_BUCKET:-gs://CHANGE-ME}

if [[ "$PROJECT" == CHANGE-ME* || "$BUCKET" == gs://CHANGE-ME* ]]; then
  echo "Set PROJECT and BUCKET in cluster/gcp_config.sh first." >&2
  exit 1
fi
