#!/usr/bin/env bash
# Run one Spark application as a Kubernetes Job (the Job pod is the driver).
#
#   k8s/bin/spark-job.sh [options] <app under src/> [app args...]
#
#   -n NAME     Job name (default: derived from the app + timestamp)
#   -x N        executor pods (default SPARK_EXECUTORS from config.env;
#               0 = local[*] inside the driver pod)
#   -m MEM      driver memory (default SPARK_DRIVER_MEMORY, e.g. 3g)
#   -e K=V      extra environment for the job (repeatable), e.g.
#               -e GOLD_ONLY=country,topic -e GOLD_WATERMARK="15 minutes"
#   -r N        pod retries (default 0; >0 = a killed driver restarts and
#               resumes from its checkpoint — fault-injection runs)
#   -d          detach: do not stream logs / wait
#   --sh CMD    run a shell command in the Spark image instead of an app
#               (reports use this to print Markdown between markers)
#
# Examples
#   k8s/bin/spark-job.sh silver/silver_job.py
#   k8s/bin/spark-job.sh -x 2 streaming/window_aggregations.py
#   k8s/bin/spark-job.sh -d -n gold-live streaming/window_aggregations.py --stream --interval 10
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl python3

NAME=""; EXEC=${SPARK_EXECUTORS:-0}; DMEM=${SPARK_DRIVER_MEMORY:-2g}; DETACH=0; BACKOFF=0
ENVS=(); SH=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -n) NAME=$2; shift 2 ;;
    -x) EXEC=$2; shift 2 ;;
    -m) DMEM=$2; shift 2 ;;
    -e) ENVS+=("$2"); shift 2 ;;
    -r) BACKOFF=$2; shift 2 ;;
    -d) DETACH=1; shift ;;
    --sh) SH=$2; shift 2 ;;
    -h|--help) sed -n '2,25p' "$0"; exit 0 ;;
    *) break ;;
  esac
done
if [[ -z "$SH" ]]; then
  APP=${1:?usage: spark-job.sh [options] <app.py under src/> [args...]}; shift
  CMD=$(python3 -c 'import json,sys; print(json.dumps(["/opt/gdelt/bin/submit.sh"]+sys.argv[1:]))' "$APP" "$@")
  base=$(basename "$APP" .py | tr '_' '-')
else
  CMD=$(python3 -c 'import json,sys; print(json.dumps(["bash","-c",sys.argv[1]]))' "$SH")
  base=sh
fi
NAME=${NAME:-${base}-$(date +%m%d-%H%M%S)}
NAME=$(echo "$NAME" | tr '[:upper:]_' '[:lower:]-' | cut -c1-52)

ENV_ARGS=(--env "SPARK_EXECUTORS=$EXEC"
          --env "SPARK_EXECUTOR_MEMORY=${SPARK_EXECUTOR_MEMORY:-2g}"
          --env "SPARK_EXECUTOR_CORES=${SPARK_EXECUTOR_CORES:-1}"
          --env "SPARK_EXECUTOR_REQUEST_CORES=${SPARK_EXECUTOR_REQUEST_CORES:-800m}")
[[ -n "${SPARK_EXECUTOR_MEMORY_OVERHEAD:-}" ]] \
  && ENV_ARGS+=(--env "SPARK_EXECUTOR_MEMORY_OVERHEAD=$SPARK_EXECUTOR_MEMORY_OVERHEAD")
for e in "${ENVS[@]}"; do ENV_ARGS+=(--env "$e"); done

python3 "$K8S_DIR/bin/render_job.py" --kind spark --name "$NAME" --namespace "$NAMESPACE" \
  --image "$SPARK_IMAGE" --target "$TARGET" --command "$CMD" --backoff "$BACKOFF" \
  --driver-memory "$DMEM" "${ENV_ARGS[@]}" | kubectl apply -f - >/dev/null
log "Job $NAME started (executors=$EXEC)  logs: kubectl -n $NAMESPACE logs -f job/$NAME"
[[ "$DETACH" == "1" ]] && exit 0
exec "$K8S_DIR/bin/wait-job.sh" "$NAME"
