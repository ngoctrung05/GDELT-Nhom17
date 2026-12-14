#!/usr/bin/env bash
# Stop paying for VMs while keeping everything: scale the node pool to 0.
# Disks (Kafka, ClickHouse, catalog) and GCS data stay; resume.sh brings the
# nodes back and the StatefulSets reattach their volumes.
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need gcloud
"$K8S_DIR/bin/pipeline.sh" live-stop || true
# The cluster's node pool (default-pool, or pool-<machine> after
# 15-change-nodes.sh).
POOL=$(gcloud container node-pools list --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" \
         --format='value(name)' | head -1)
gcloud container clusters resize "$GKE_CLUSTER" --zone "$GCP_ZONE" \
  --node-pool "$POOL" --num-nodes 0 --quiet
log "Paused: no VM cost now (disks and buckets still cost a few cents/day)."
