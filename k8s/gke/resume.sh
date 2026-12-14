#!/usr/bin/env bash
# Bring the paused cluster back (node pool -> GKE_NODES) and wait for the stack.
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need gcloud kubectl
# The cluster's node pool (default-pool, or pool-<machine> after
# 15-change-nodes.sh).
POOL=$(gcloud container node-pools list --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" \
         --format='value(name)' | head -1)
gcloud container clusters resize "$GKE_CLUSTER" --zone "$GCP_ZONE" \
  --node-pool "$POOL" --num-nodes "$GKE_NODES" --quiet
gcloud container clusters get-credentials "$GKE_CLUSTER" --zone "$GCP_ZONE" >/dev/null
kc rollout status statefulset/kafka --timeout=15m
kc rollout status statefulset/clickhouse --timeout=10m
kc rollout status statefulset/lake-catalog --timeout=10m
log "Resumed. Live jobs are NOT restarted automatically: k8s/bin/pipeline.sh live-start"
