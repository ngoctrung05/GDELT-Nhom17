#!/usr/bin/env bash
# Run the GDELT producer (or replay / any script of the ingest image) as a Job.
#
#   k8s/bin/ingest-job.sh [-n NAME] [-d] [--replay] [producer/replay args...]
#
#   Backfill (archive to the raw zone + publish; resumable):
#     k8s/bin/ingest-job.sh -n backfill --start-date 2024-01-01 --end-date 2024-01-28 --skip-existing
#   Paced simulated-live replay from the raw zone (20 s per 15-min slot):
#     k8s/bin/ingest-job.sh -n replay --replay --start 2024-01-20 --end 2024-01-21T23:45 --slot-seconds 20
#   Live tail: use the ingest-follow Deployment instead (scale to 1).
#   --sh CMD runs a shell command in the ingest image (reports).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl python3
NAME=""; DETACH=0; SCRIPT=/app/src/ingestion/gdelt_producer.py; SHCMD=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -n) NAME=$2; shift 2 ;;
    -d) DETACH=1; shift ;;
    --replay) SCRIPT=/app/src/ingestion/replay.py; shift ;;
    --script) SCRIPT=$2; shift 2 ;;
    --sh) SHCMD=$2; shift 2 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) break ;;
  esac
done
NAME=${NAME:-ingest-$(date +%m%d-%H%M%S)}
if [[ -n "$SHCMD" ]]; then
  CMD=$(python3 -c 'import json,sys; print(json.dumps(["sh","-c",sys.argv[1]]))' "$SHCMD")
else
  CMD=$(python3 -c 'import json,sys; print(json.dumps(["python",sys.argv[1]]+sys.argv[2:]))' "$SCRIPT" "$@")
fi
python3 "$K8S_DIR/bin/render_job.py" --kind plain --name "$NAME" --namespace "$NAMESPACE" \
  --image "$INGEST_IMAGE" --target "$TARGET" --command "$CMD" --backoff 2 \
  | kubectl apply -f - >/dev/null
log "Job $NAME started  logs: kubectl -n $NAMESPACE logs -f job/$NAME"
[[ "$DETACH" == "1" ]] && exit 0
exec "$K8S_DIR/bin/wait-job.sh" "$NAME"
