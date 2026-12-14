#!/usr/bin/env bash
# Build the Spark and ingest images and push them to Artifact Registry.
# Re-run (with a new IMAGE_TAG in config.env) after changing code under src/.
source "$(dirname "${BASH_SOURCE[0]}")/../bin/lib.sh"
need docker gcloud
[[ "$TARGET" == "gke" ]] || { echo "Set TARGET=gke in $CONFIG" >&2; exit 1; }
gcloud auth configure-docker "${GCP_REGION}-docker.pkg.dev" --quiet >/dev/null
cd "$ROOT_DIR"
log "Building $SPARK_IMAGE"
docker build -f docker/spark/Dockerfile -t "$SPARK_IMAGE" .
log "Building $INGEST_IMAGE"
docker build -f docker/ingest/Dockerfile -t "$INGEST_IMAGE" .
docker push "$SPARK_IMAGE"
docker push "$INGEST_IMAGE"
log "Images pushed. Next: k8s/bin/deploy.sh"
