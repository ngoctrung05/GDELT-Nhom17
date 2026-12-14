#!/usr/bin/env bash
# Delete the cluster and its disks to stop all compute/disk charges.
#   k8s/gke/99-teardown.sh                 keep buckets (raw zone + lake) and images
#   k8s/gke/99-teardown.sh --purge-data    also delete both buckets and the images
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need gcloud kubectl
read -r -p "Delete cluster $GKE_CLUSTER in $GCP_PROJECT? Type the cluster name to confirm: " ans
[[ "$ans" == "$GKE_CLUSTER" ]] || { echo "aborted"; exit 1; }
# Deleting the namespace first deletes the PVCs and therefore their disks;
# disks of a deleted cluster are otherwise left behind (and billed).
kubectl delete namespace "$NAMESPACE" --wait=true --timeout=10m || true
gcloud container clusters delete "$GKE_CLUSTER" --zone "$GCP_ZONE" --quiet
left=$(gcloud compute disks list --filter="name~^pvc-" --format="value(name,zone)")
if [[ -n "$left" ]]; then
  echo "Leftover persistent disks (still billed):"; echo "$left"
  echo "Delete with: gcloud compute disks delete <name> --zone <zone>"
fi
if [[ "${1:-}" == "--purge-data" ]]; then
  gcloud storage rm -r "gs://$GCS_RAW_BUCKET" "gs://$GCS_LAKE_BUCKET" || true
  gcloud artifacts repositories delete gdelt --location="$GCP_REGION" --quiet || true
fi
log "Teardown done. Check the billing page the next day: Billing -> Reports."
