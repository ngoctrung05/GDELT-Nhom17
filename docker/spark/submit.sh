#!/usr/bin/env bash
# spark-submit wrapper for the GDELT jobs inside Kubernetes.
#
#   submit.sh <app path relative to src/> [app args...]
#   e.g. submit.sh streaming/window_aggregations.py --stream --interval 10
#
# The pod running this script IS the Spark driver (client mode). Behaviour is
# driven by environment variables (set by k8s/bin/spark-job.sh):
#
#   SPARK_EXECUTORS=0         local[*] inside the driver pod (k3d / small jobs)
#   SPARK_EXECUTORS=N (>0)    N executor pods scheduled by Spark on Kubernetes
#   SPARK_DRIVER_MEMORY       driver heap (default 2g)
#   SPARK_EXECUTOR_MEMORY / SPARK_EXECUTOR_CORES / SPARK_EXECUTOR_REQUEST_CORES
#   SPARK_EXECUTOR_MEMORY_OVERHEAD  off-heap room per executor pod (RocksDB
#                             state lives off-heap; Spark's default is only
#                             max(384m, 10%))
#   SPARK_IMAGE               executor image (same image as the driver)
#   POD_NAMESPACE / POD_IP    downward API (driver address for executors)
#   GOOGLE_APPLICATION_CREDENTIALS  optional GCP key file (secret gcp-sa, also
#                             mounted into executors). Not used on GKE: the
#                             executors run as KSA spark like the driver, and
#                             Workload Identity provides GCS credentials.
#   CHECKPOINT_PVC            PVC mounted at /opt/spark/checkpoints on executors
#                             (k3d; on GKE checkpoints live on gs://)
set -euo pipefail

APP=${1:?usage: submit.sh <app.py under src/> [args...]}
shift
SRC=${GDELT_SRC:-/opt/gdelt/src}
EXECUTORS=${SPARK_EXECUTORS:-0}

args=(
  --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-2g}"
  --conf "spark.ui.showConsoleProgress=false"
)

if [[ "$EXECUTORS" -gt 0 ]]; then
  SA_DIR=/var/run/secrets/kubernetes.io/serviceaccount
  args+=(
    --master "k8s://https://${KUBERNETES_SERVICE_HOST}:${KUBERNETES_SERVICE_PORT}"
    --deploy-mode client
    --conf "spark.kubernetes.namespace=${POD_NAMESPACE:?POD_NAMESPACE not set}"
    --conf "spark.kubernetes.container.image=${SPARK_IMAGE:?SPARK_IMAGE not set}"
    --conf "spark.kubernetes.container.image.pullPolicy=${SPARK_IMAGE_PULL_POLICY:-IfNotPresent}"
    --conf "spark.kubernetes.authenticate.caCertFile=${SA_DIR}/ca.crt"
    --conf "spark.kubernetes.authenticate.oauthTokenFile=${SA_DIR}/token"
    # Executors run under the driver's service account: on GKE it carries
    # the Workload Identity binding that grants GCS access.
    --conf "spark.kubernetes.authenticate.executor.serviceAccountName=${SPARK_SERVICE_ACCOUNT:-spark}"
    # Executors are owned by this driver pod: deleting the driver (fault
    # injection) garbage-collects its executors.
    --conf "spark.kubernetes.driver.pod.name=${HOSTNAME}"
    --conf "spark.kubernetes.executor.podNamePrefix=${SPARK_APP_NAME:-${HOSTNAME}}"
    --conf "spark.driver.host=${POD_IP:?POD_IP not set}"
    --conf "spark.driver.bindAddress=0.0.0.0"
    --conf "spark.driver.port=7078"
    --conf "spark.blockManager.port=7079"
    --conf "spark.executor.instances=${EXECUTORS}"
    --conf "spark.executor.cores=${SPARK_EXECUTOR_CORES:-1}"
    --conf "spark.kubernetes.executor.request.cores=${SPARK_EXECUTOR_REQUEST_CORES:-800m}"
    --conf "spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-2g}"
    ${SPARK_EXECUTOR_MEMORY_OVERHEAD:+--conf "spark.executor.memoryOverhead=${SPARK_EXECUTOR_MEMORY_OVERHEAD}"}
    --conf "spark.kubernetes.executor.label.app=gdelt-spark-executor"
    --conf "spark.kubernetes.executor.label.spark-job=${SPARK_APP_NAME:-${HOSTNAME}}"
    # A lost executor is replaced; give up only after repeated failures.
    --conf "spark.kubernetes.executor.deleteOnTermination=true"
  )
  # Same environment on executors (Kafka/S3/ClickHouse settings are read by
  # the driver, but the storage clients run on executors too).
  for v in S3_ENDPOINT_URL S3_ACCESS_KEY_ID S3_SECRET_ACCESS_KEY S3_REGION \
           LAKE_FILE_IO GCP_PROJECT SPARK_STATE_STORE; do
    if [[ -n "${!v:-}" ]]; then
      args+=(--conf "spark.executorEnv.${v}=${!v}")
    fi
  done
  if [[ -n "${GOOGLE_APPLICATION_CREDENTIALS:-}" ]]; then
    args+=(
      --conf "spark.kubernetes.executor.secrets.${GCP_SECRET_NAME:-gcp-sa}=$(dirname "$GOOGLE_APPLICATION_CREDENTIALS")"
      --conf "spark.executorEnv.GOOGLE_APPLICATION_CREDENTIALS=${GOOGLE_APPLICATION_CREDENTIALS}"
    )
  fi
  if [[ -n "${CHECKPOINT_PVC:-}" ]]; then
    p=spark.kubernetes.executor.volumes.persistentVolumeClaim.checkpoints
    args+=(
      --conf "${p}.options.claimName=${CHECKPOINT_PVC}"
      --conf "${p}.mount.path=/opt/spark/checkpoints"
      --conf "${p}.mount.readOnly=false"
    )
  fi
else
  args+=(--master "local[${SPARK_LOCAL_CORES:-*}]")
fi

echo "[submit] app=${APP} executors=${EXECUTORS} args=$*" >&2
exec /opt/spark/bin/spark-submit "${args[@]}" "${SRC}/${APP}" "$@"
