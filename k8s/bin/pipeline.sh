#!/usr/bin/env bash
# The pipeline stages as Kubernetes Jobs (same applications as docker-compose).
#
#   k8s/bin/pipeline.sh silver       Events + GKG Silver (Iceberg)
#   k8s/bin/pipeline.sh gold         Gold windows: drain the Kafka backlog once
#   k8s/bin/pipeline.sh bursts       score every window + print rising topics
#   k8s/bin/pipeline.sh batch        silver + gold + bursts (after a backfill)
#   k8s/bin/pipeline.sh live-start [--no-follow]
#                                    continuous Gold (10 s trigger) + bursts
#                                    --follow + live GDELT ingestion
#                                    (--no-follow: no live GDELT — for a paced
#                                    replay demo of 2024 data; live 2026 data
#                                    would push the watermark past 2024 and
#                                    every replayed row would be dropped late)
#   k8s/bin/pipeline.sh live-stop    stop the three live components
#
# Env: GOLD_DRIVER_MEMORY (3g), SPARK_EXECUTORS (config.env).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
BIN="$K8S_DIR/bin"
GOLD_MEM=${GOLD_DRIVER_MEMORY:-3g}
# Four stateful queries share the Gold executors: when the container has no room
# left for page cache, RocksDB re-reads its files from disk and then is OOMKilled.
GOLD_ENV=()
[[ -n "${GOLD_EXECUTOR_MEMORY_OVERHEAD:-}" ]] \
  && GOLD_ENV=(-e "SPARK_EXECUTOR_MEMORY_OVERHEAD=$GOLD_EXECUTOR_MEMORY_OVERHEAD")

silver() {
  "$BIN/spark-job.sh" -n "silver-$(date +%m%d-%H%M%S)" silver/silver_job.py
  "$BIN/spark-job.sh" -n "gkg-silver-$(date +%m%d-%H%M%S)" silver/gkg_silver_job.py
}
gold() { "$BIN/spark-job.sh" -m "$GOLD_MEM" -n "gold-$(date +%m%d-%H%M%S)" streaming/window_aggregations.py; }
bursts() { "$BIN/spark-job.sh" -n "bursts-$(date +%m%d-%H%M%S)" analytics/burst_detection.py --all --top 15; }

case "${1:-}" in
  silver) silver ;;
  gold) gold ;;
  bursts) bursts ;;
  batch) silver; gold; bursts ;;
  live-start)
    # The live Gold job resumes the canonical checkpoints (gold above must
    # have drained the backlog first). -r 5: a killed driver restarts and
    # resumes from its checkpoint.
    "$BIN/spark-job.sh" -d -r 5 -m "$GOLD_MEM" "${GOLD_ENV[@]}" -n gold-live \
      streaming/window_aggregations.py --stream --interval 10
    "$BIN/spark-job.sh" -d -r 5 -n bursts-live \
      analytics/burst_detection.py --follow --interval 20
    if [[ "${2:-}" != "--no-follow" ]]; then
      kc scale deployment/ingest-follow --replicas=1
    fi
    mkdir -p "$ROOT_DIR/docs/cluster"
    date -u +"%Y-%m-%d %H:%M:%S" > "$ROOT_DIR/docs/cluster/live_start_ts"
    log "Live pipeline started. Watch: kubectl -n $NAMESPACE logs -f job/gold-live"
    ;;
  live-stop)
    kc scale deployment/ingest-follow --replicas=0
    kc delete job gold-live bursts-live --ignore-not-found
    log "Live pipeline stopped (checkpoints kept; live-start resumes)."
    ;;
  *) sed -n '2,19p' "$0"; exit 1 ;;
esac
