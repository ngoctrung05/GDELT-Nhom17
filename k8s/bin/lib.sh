#!/usr/bin/env bash
# Shared helpers for k8s/bin, k8s/k3d and k8s/gke scripts. Source it:
#   source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
set -euo pipefail

K8S_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROOT_DIR="$(dirname "$K8S_DIR")"
CONFIG="${GDELT_K8S_CONFIG:-$K8S_DIR/config.env}"
SECRETS_DIR="$K8S_DIR/.secrets"

if [[ ! -f "$CONFIG" ]]; then
  echo "Missing $CONFIG — create it first:  cp k8s/config.example.env k8s/config.env" >&2
  exit 1
fi
# shellcheck disable=SC1090
set -a; source "$CONFIG"; set +a

TARGET=${TARGET:-k3d}
NAMESPACE=${NAMESPACE:-gdelt}
IMAGE_TAG=${IMAGE_TAG:-v1}
if [[ "$TARGET" == "gke" ]]; then
  : "${GCP_PROJECT:?set GCP_PROJECT in $CONFIG}"
  GCS_RAW_BUCKET=${GCS_RAW_BUCKET:-${GCP_PROJECT}-gdelt-raw}
  GCS_LAKE_BUCKET=${GCS_LAKE_BUCKET:-${GCP_PROJECT}-gdelt-lake}
  IMAGE_REGISTRY="${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT}/gdelt"
  CHECKPOINT_BASE="gs://${GCS_LAKE_BUCKET}/checkpoints"
  # Pod identity (Workload Identity: KSA spark -> this GSA; no key files) and
  # the node identity (image pulls, logs, metrics).
  GCP_SA="gdelt-pipeline@${GCP_PROJECT}.iam.gserviceaccount.com"
  GKE_NODE_SA="gdelt-nodes@${GCP_PROJECT}.iam.gserviceaccount.com"
else
  IMAGE_REGISTRY=${IMAGE_REGISTRY:-docker.io/library}
  CHECKPOINT_BASE=/opt/spark/checkpoints
fi
SPARK_IMAGE="${IMAGE_REGISTRY}/gdelt-spark:${IMAGE_TAG}"
INGEST_IMAGE="${IMAGE_REGISTRY}/gdelt-ingest:${IMAGE_TAG}"
export TARGET NAMESPACE IMAGE_TAG IMAGE_REGISTRY SPARK_IMAGE INGEST_IMAGE CHECKPOINT_BASE \
       GCS_RAW_BUCKET GCS_LAKE_BUCKET GCP_SA GKE_NODE_SA

kc() { kubectl -n "$NAMESPACE" "$@"; }

need() {
  for c in "$@"; do
    command -v "$c" >/dev/null 2>&1 || { echo "Required command not found: $c" >&2; exit 1; }
  done
}

log() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }

# Print the text between "<<<GDELT-BEGIN>>>" and "<<<GDELT-END>>>" lines of a
# job's logs (reports print their Markdown between these markers so Spark's
# own log lines can be filtered out).
extract_marked() { sed -n '/^<<<GDELT-BEGIN>>>$/,/^<<<GDELT-END>>>$/p' | sed '1d;$d'; }
