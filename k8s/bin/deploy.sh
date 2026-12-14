#!/usr/bin/env bash
# Deploy (or update) the whole GDELT stack into the current kubectl context.
#   k8s/bin/deploy.sh
# Idempotent: safe to re-run after changing config.env, the ClickHouse SQL,
# the Grafana dashboard or the manifests.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl python3

log "Context: $(kubectl config current-context)  target=$TARGET  namespace=$NAMESPACE"
if [[ "$TARGET" == "gke" && "$(kubectl config current-context)" != gke_* ]]; then
  echo "kubectl points at '$(kubectl config current-context)', not a GKE cluster — run k8s/gke/10-create-cluster.sh (it fetches credentials) or switch context." >&2
  exit 1
fi
if [[ "$TARGET" == "k3d" && "$(kubectl config current-context)" != k3d-* ]]; then
  echo "kubectl points at '$(kubectl config current-context)', not k3d — run k8s/k3d/up.sh first." >&2
  exit 1
fi

kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

apply_stdin() { kubectl apply --server-side --force-conflicts -f - >/dev/null; }

log "Secrets"
if [[ "$TARGET" == "gke" ]]; then
  # Every pod reaches GCS through Workload Identity: no key file, no HMAC
  # key (both are blocked by the org's secure-by-default policy).
  S3_ACCESS_KEY_ID=unused; S3_SECRET_ACCESS_KEY=unused
  kc delete secret gcp-sa --ignore-not-found >/dev/null   # left by older versions
else
  S3_ACCESS_KEY_ID=test; S3_SECRET_ACCESS_KEY=test
fi
kc create secret generic gdelt-secrets \
  --from-literal=S3_ACCESS_KEY_ID="$S3_ACCESS_KEY_ID" \
  --from-literal=S3_SECRET_ACCESS_KEY="$S3_SECRET_ACCESS_KEY" \
  --from-literal=LAKE_CATALOG_PASSWORD="${LAKE_CATALOG_PASSWORD:-iceberg}" \
  --from-literal=CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-gdelt}" \
  --from-literal=GRAFANA_ADMIN_PASSWORD="${GRAFANA_ADMIN_PASSWORD:-admin}" \
  --dry-run=client -o yaml | apply_stdin

log "ConfigMap gdelt-config (job environment)"
envfile=$(mktemp); trap 'rm -f "$envfile"' EXIT
{
  echo "KAFKA_BOOTSTRAP=kafka:29092"
  echo "LAKE_CATALOG_URI=jdbc:postgresql://lake-catalog:5432/iceberg"
  echo "LAKE_CATALOG_USER=iceberg"
  echo "CLICKHOUSE_URL=http://clickhouse:8123"
  echo "CLICKHOUSE_USER=gdelt"
  echo "METRICS_ENABLED=1"
  echo "SPARK_IMAGE=$SPARK_IMAGE"
  echo "GOLD_CHECKPOINT_BASE=$CHECKPOINT_BASE"
  echo "SILVER_CHECKPOINT=$CHECKPOINT_BASE/silver"
  echo "GKG_SILVER_CHECKPOINT=$CHECKPOINT_BASE/gkg-silver"
  echo "BURST_CHECKPOINT=$CHECKPOINT_BASE/bursts"
  if [[ "$TARGET" == "gke" ]]; then
    echo "RAW_STORE=gcs"
    echo "S3_RAW_BUCKET=$GCS_RAW_BUCKET"
    echo "LAKE_FILE_IO=gcs"
    echo "LAKE_WAREHOUSE=gs://$GCS_LAKE_BUCKET/warehouse"
    echo "GCP_PROJECT=$GCP_PROJECT"
  else
    echo "S3_ENDPOINT_URL=http://s3:4566"
    echo "S3_REGION=us-east-1"
    echo "S3_RAW_BUCKET=gdelt-raw"
    echo "LAKE_FILE_IO=s3"
    echo "LAKE_WAREHOUSE=s3://gdelt-lake/warehouse"
    echo "CHECKPOINT_PVC=spark-checkpoints"
  fi
} > "$envfile"
kc create configmap gdelt-config --from-env-file="$envfile" --dry-run=client -o yaml | apply_stdin

log "ConfigMaps from repo files (ClickHouse SQL/users, Grafana provisioning)"
kc create configmap clickhouse-init --from-file="$ROOT_DIR/docker/clickhouse/init" \
  --dry-run=client -o yaml | apply_stdin
kc create configmap clickhouse-users --from-file="$ROOT_DIR/docker/clickhouse/users.d/gdelt.xml" \
  --dry-run=client -o yaml | apply_stdin
kc create configmap grafana-datasources \
  --from-file="$ROOT_DIR/docker/grafana/provisioning/datasources" --dry-run=client -o yaml | apply_stdin
kc create configmap grafana-dashboard-providers \
  --from-file="$ROOT_DIR/docker/grafana/provisioning/dashboards" --dry-run=client -o yaml | apply_stdin
kc create configmap grafana-dashboards --from-file="$ROOT_DIR/docker/grafana/dashboards" \
  --dry-run=client -o yaml | apply_stdin
if [[ "$TARGET" == "k3d" ]]; then
  kc create configmap localstack-init --from-file="$ROOT_DIR/docker/localstack/init" \
    --dry-run=client -o yaml | apply_stdin
fi

log "Manifests (overlay $TARGET)"
kubectl kustomize "$K8S_DIR/overlays/$TARGET" \
  | sed -e "s#__REGISTRY__#${IMAGE_REGISTRY}#g" -e "s#__TAG__#${IMAGE_TAG}#g" \
        -e "s#__GCP_SA__#${GCP_SA:-}#g" \
  | kubectl apply --server-side --force-conflicts -f -
# ConfigMap content changes do not restart pods by themselves.
kc rollout restart deployment/grafana >/dev/null 2>&1 || true

log "Waiting for the stateful services (first start pulls images: a few minutes)"
[[ "$TARGET" == "k3d" ]] && kc rollout status deployment/localstack --timeout=10m
kc rollout status statefulset/kafka --timeout=15m
kc rollout status statefulset/lake-catalog --timeout=10m
kc rollout status statefulset/clickhouse --timeout=10m
kc rollout status deployment/grafana --timeout=10m

"$K8S_DIR/bin/create-topics.sh"

log "Deployed. Next: k8s/bin/status.sh, then the run guide (docs/guide/)."
