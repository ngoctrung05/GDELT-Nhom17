#!/usr/bin/env bash
# One-time Google Cloud setup for the project in config.env (GCP_PROJECT):
#   APIs, two GCS buckets (raw zone with versioning, lake), the pipeline
#   service account (access to only those buckets; used by the Spark and
#   ingestion pods via Workload Identity), a dedicated node service account,
#   an Artifact Registry repository and a budget alert.
# Safe to re-run (existing resources are kept).
#
# No keys of any kind: organizations created since 2024 enforce
# constraints/iam.disableServiceAccountKeyCreation by default — it rejects
# service-account key files *and* HMAC keys (HTTP 412) — and the same
# "secure by default" set leaves the default compute service account without
# roles — GKE nodes running as it could not pull from Artifact Registry.
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need gcloud
[[ "$TARGET" == "gke" ]] || { echo "Set TARGET=gke in $CONFIG" >&2; exit 1; }
gcloud config set project "$GCP_PROJECT" >/dev/null
mkdir -p "$SECRETS_DIR"; chmod 700 "$SECRETS_DIR"

log "Enabling APIs (first time: ~1-2 min)"
gcloud services enable container.googleapis.com artifactregistry.googleapis.com \
  storage.googleapis.com iam.googleapis.com billingbudgets.googleapis.com \
  cloudresourcemanager.googleapis.com

log "Buckets gs://$GCS_RAW_BUCKET (versioned raw zone) and gs://$GCS_LAKE_BUCKET"
for b in "$GCS_RAW_BUCKET" "$GCS_LAKE_BUCKET"; do
  gcloud storage buckets describe "gs://$b" >/dev/null 2>&1 \
    || gcloud storage buckets create "gs://$b" --location="$GCP_REGION" --uniform-bucket-level-access
done
gcloud storage buckets update "gs://$GCS_RAW_BUCKET" --versioning >/dev/null

ensure_sa() {  # ensure_sa <email> <display name>
  gcloud iam service-accounts describe "$1" >/dev/null 2>&1 \
    || gcloud iam service-accounts create "${1%%@*}" --display-name="$2"
  # A new service account takes a few seconds to become visible to IAM.
  for _ in $(seq 1 12); do
    gcloud iam service-accounts describe "$1" >/dev/null 2>&1 && return 0
    sleep 5
  done
  echo "Service account $1 not visible after 60 s" >&2; return 1
}

log "Pipeline service account $GCP_SA (bucket-scoped access only)"
ensure_sa "$GCP_SA" "GDELT pipeline"
for b in "$GCS_RAW_BUCKET" "$GCS_LAKE_BUCKET"; do
  gcloud storage buckets add-iam-policy-binding "gs://$b" \
    --member="serviceAccount:$GCP_SA" --role=roles/storage.admin >/dev/null
done

# Key files left by earlier versions of this script (empty when the org
# policy refused them) are no longer used.
rm -f "$SECRETS_DIR/gcp-sa.json" "$SECRETS_DIR/hmac.env" "$SECRETS_DIR"/.hmac.*

log "Node service account $GKE_NODE_SA (image pulls, logs, metrics)"
ensure_sa "$GKE_NODE_SA" "GDELT GKE nodes"
gcloud projects add-iam-policy-binding "$GCP_PROJECT" --condition=None \
  --member="serviceAccount:$GKE_NODE_SA" --role=roles/container.defaultNodeServiceAccount >/dev/null

log "Artifact Registry repository gdelt in $GCP_REGION"
gcloud artifacts repositories describe gdelt --location="$GCP_REGION" >/dev/null 2>&1 \
  || gcloud artifacts repositories create gdelt --repository-format=docker --location="$GCP_REGION"
gcloud artifacts repositories add-iam-policy-binding gdelt --location="$GCP_REGION" \
  --member="serviceAccount:$GKE_NODE_SA" --role=roles/artifactregistry.reader >/dev/null

if [[ -n "${BILLING_ACCOUNT:-}" ]]; then
  if ! gcloud billing budgets list --billing-account="$BILLING_ACCOUNT" --format='value(displayName)' \
       | grep -qx gdelt-capstone; then
    log "Budget alert gdelt-capstone (${BUDGET_USD:-300} USD, mails at 17/33/67/100%)"
    # EXCLUDE_ALL_CREDITS: with the free-trial credit the net cost stays 0,
    # so alerts must track gross spend to be useful.
    gcloud billing budgets create --billing-account="$BILLING_ACCOUNT" \
      --display-name=gdelt-capstone --budget-amount="${BUDGET_USD:-300}USD" \
      --filter-projects="projects/$GCP_PROJECT" --credit-types-treatment=EXCLUDE_ALL_CREDITS \
      --threshold-rule=percent=0.17 --threshold-rule=percent=0.33 \
      --threshold-rule=percent=0.67 --threshold-rule=percent=1.0
  fi
else
  echo "BILLING_ACCOUNT empty — budget alert skipped (create it in the console: Billing -> Budgets & alerts)."
fi
log "Project ready. Next: k8s/gke/10-create-cluster.sh"
