#!/usr/bin/env bash
# Move the running cluster to GKE_NODES x GKE_MACHINE (config.env) without
# losing anything: create a new node pool, then delete the old one(s). GKE
# drains the old nodes; the StatefulSets (Kafka, ClickHouse, catalog) restart
# on the new nodes and re-attach their persistent disks (same zone); GCS data
# is untouched. ~10 minutes; Kafka is briefly unavailable while it moves.
#
#   k8s/gke/15-change-nodes.sh
#
# Stop Spark/ingest Jobs first (they would be killed mid-run by the drain).
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need gcloud kubectl
[[ "$TARGET" == "gke" ]] || { echo "Set TARGET=gke in $CONFIG" >&2; exit 1; }
gcloud config set project "$GCP_PROJECT" >/dev/null

NEW_POOL="pool-${GKE_MACHINE}"
pools=$(gcloud container node-pools list --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" \
          --format='value(name)')
old_pools=$(grep -vx "$NEW_POOL" <<<"$pools" || true)

running=$(kc get jobs -o jsonpath='{range .items[?(@.status.active)]}{.metadata.name}{" "}{end}' 2>/dev/null || true)
if [[ -n "$running" ]]; then
  echo "Jobs still active: $running" >&2
  echo "Delete them first (kubectl -n $NAMESPACE delete job <name>) and re-run." >&2
  exit 1
fi

if ! grep -qx "$NEW_POOL" <<<"$pools"; then
  log "Creating node pool $NEW_POOL: ${GKE_NODES} x ${GKE_MACHINE}"
  gcloud container node-pools create "$NEW_POOL" --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" \
    --machine-type "$GKE_MACHINE" --num-nodes "$GKE_NODES" \
    --disk-type pd-standard --disk-size "$GKE_DISK_GB" \
    --service-account "$GKE_NODE_SA" --workload-metadata GKE_METADATA
fi

for p in $old_pools; do
  log "Deleting old node pool $p (pods move to $NEW_POOL)"
  gcloud container node-pools delete "$p" --cluster "$GKE_CLUSTER" --zone "$GCP_ZONE" --quiet
done

log "Waiting for the stack on the new nodes"
kc rollout status statefulset/kafka --timeout=15m
kc rollout status statefulset/lake-catalog --timeout=10m
kc rollout status statefulset/clickhouse --timeout=10m
kc rollout status deployment/grafana --timeout=10m
kc rollout status deployment/kafka-lag --timeout=10m
kubectl get nodes -o custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory
log "Nodes changed. Next: k8s/bin/status.sh"
