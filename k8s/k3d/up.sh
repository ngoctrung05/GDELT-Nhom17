#!/usr/bin/env bash
# Local Kubernetes rehearsal on the laptop with k3d (free).
#   k8s/k3d/up.sh      create cluster "gdelt", build + import images, deploy
# Stop docker-compose first (RAM: both stacks together do not fit in 14 GB):
#   docker compose stop
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need docker k3d kubectl
[[ "$TARGET" == "k3d" ]] || { echo "Set TARGET=k3d in $CONFIG" >&2; exit 1; }
CLUSTER=gdelt
if ! k3d cluster list -o json | grep -q "\"name\": *\"$CLUSTER\""; then
  log "Creating k3d cluster $CLUSTER (1 node, traefik disabled)"
  k3d cluster create "$CLUSTER" --servers 1 --agents 0 \
    --k3s-arg "--disable=traefik@server:0" --wait
fi
kubectl config use-context "k3d-$CLUSTER" >/dev/null
"$K8S_DIR/k3d/images.sh"
"$K8S_DIR/bin/deploy.sh"
