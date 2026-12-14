#!/usr/bin/env bash
# Create the GKE Standard zonal cluster (the one free zonal management fee)
# and point kubectl at it. ~5-8 minutes.
#
# Identity: nodes run as the dedicated node service account from
# 00-setup-project.sh; pods get GCP credentials through Workload Identity —
# the Kubernetes service accounts `spark` (driver + executors) and
# `gdelt-ingest` (producer, replay, inventory) act as the pipeline service
# account, so no key of any kind exists.
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need gcloud kubectl
[[ "$TARGET" == "gke" ]] || { echo "Set TARGET=gke in $CONFIG" >&2; exit 1; }
gcloud config set project "$GCP_PROJECT" >/dev/null
gcloud iam service-accounts describe "$GKE_NODE_SA" >/dev/null 2>&1 \
  || { echo "Missing $GKE_NODE_SA — run k8s/gke/00-setup-project.sh first." >&2; exit 1; }

if ! gcloud container clusters describe "$GKE_CLUSTER" --zone "$GCP_ZONE" >/dev/null 2>&1; then
  log "Creating $GKE_CLUSTER: ${GKE_NODES} x ${GKE_MACHINE}, ${GKE_DISK_GB} GB pd-standard boot disks"
  gcloud container clusters create "$GKE_CLUSTER" --zone "$GCP_ZONE" \
    --num-nodes "$GKE_NODES" --machine-type "$GKE_MACHINE" \
    --disk-type pd-standard --disk-size "$GKE_DISK_GB" \
    --service-account "$GKE_NODE_SA" \
    --workload-pool "${GCP_PROJECT}.svc.id.goog" \
    --release-channel regular --logging=SYSTEM --monitoring=SYSTEM \
    --no-enable-managed-prometheus
fi

# The binding needs the cluster's workload identity pool, so it lives here
# rather than in 00-setup-project.sh. Idempotent.
for ksa in spark gdelt-ingest; do
  log "Workload Identity: KSA $NAMESPACE/$ksa -> $GCP_SA"
  gcloud iam service-accounts add-iam-policy-binding "$GCP_SA" \
    --role roles/iam.workloadIdentityUser \
    --member "serviceAccount:${GCP_PROJECT}.svc.id.goog[${NAMESPACE}/${ksa}]" >/dev/null
done

gcloud container clusters get-credentials "$GKE_CLUSTER" --zone "$GCP_ZONE"
kubectl get nodes -o wide
log "Cluster ready. Next: k8s/gke/20-build-push.sh, then k8s/bin/deploy.sh"
