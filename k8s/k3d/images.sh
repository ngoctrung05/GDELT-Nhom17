#!/usr/bin/env bash
# Build the two project images and import them into the k3d cluster.
# Re-run after changing code under src/ (the Spark image bakes it in).
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need docker k3d
cd "$ROOT_DIR"
log "Building images (tag $IMAGE_TAG)"
docker build -q -f docker/spark/Dockerfile -t "gdelt-spark:$IMAGE_TAG" . >/dev/null
docker build -q -f docker/ingest/Dockerfile -t "gdelt-ingest:$IMAGE_TAG" . >/dev/null
log "Importing into k3d"
k3d image import -c gdelt "gdelt-spark:$IMAGE_TAG" "gdelt-ingest:$IMAGE_TAG"
