#!/usr/bin/env bash
set -euo pipefail

# Live / simulated-live run (W7 latency measurement, W9 demo):
#   1. continuous Gold job  (--stream; RESUMES the canonical checkpoints, so
#      state and aggregates continue exactly where the backfill stopped)
#   2. continuous burst detection (--follow on the Gold changelog)
#   3. Kafka offset/lag monitor -> ClickHouse
#   4. paced ingestion of a day NOT yet in the pipeline, straight from GDELT:
#      SLOT_SECONDS wall seconds per 15-min slot (30 = 30x real time)
#   5. drain, then print the end-to-end latency summary
#
#   ./scripts/run_live_demo.sh [DATE] [SLOT_SECONDS] [MAX_SLOTS]
#   ./scripts/run_live_demo.sh 2024-01-08 30 48      # 12 h of news in 24 min
#   KEEP_RUNNING=1 ./scripts/run_live_demo.sh ...    # leave jobs up for Grafana
#   DATE=follow -> real live tail of GDELT (Ctrl-C to stop)
#
# Do NOT point this at data already in Kafka: a fresh stream would recompute
# partial windows and upsert them over complete ones (use replay.py into a
# suffixed experiment instead).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

DATE=${1:-2024-01-08}
SLOT_SECONDS=${2:-30}
MAX_SLOTS=${3:-0}
GOLD_INTERVAL=${GOLD_INTERVAL:-10}
BURST_INTERVAL=${BURST_INTERVAL:-20}
DRAIN_SECONDS=${DRAIN_SECONDS:-90}
PYTHON=".venv/bin/python3"; [[ -x "$PYTHON" ]] || PYTHON="python3"
START_TS=$(date -u +"%Y-%m-%d %H:%M:%S")
LOG_DIR=docs/.w7_live; mkdir -p "$LOG_DIR"

cleanup() {
  [[ -n "${LAG_PID:-}" ]] && kill "$LAG_PID" 2>/dev/null || true
  if [[ "${KEEP_RUNNING:-0}" != "1" ]]; then
    docker stop gdelt-gold-live gdelt-bursts-live >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

docker compose up -d >/dev/null
./scripts/create_topics.sh >/dev/null
docker compose build spark >/dev/null
docker rm -f gdelt-gold-live gdelt-bursts-live >/dev/null 2>&1 || true

echo "==> [1/5] continuous Gold job (trigger ${GOLD_INTERVAL}s)"
docker compose run -d --rm --no-deps --name gdelt-gold-live spark spark-submit \
  --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-3g}" \
  /workspace/src/streaming/window_aggregations.py --stream --interval "$GOLD_INTERVAL" >/dev/null

echo "==> [2/5] continuous burst detection (trigger ${BURST_INTERVAL}s)"
docker compose run -d --rm --no-deps --name gdelt-bursts-live spark spark-submit \
  --conf spark.driver.memory=2g \
  /workspace/src/analytics/burst_detection.py --follow --interval "$BURST_INTERVAL" >/dev/null

echo "==> [3/5] Kafka lag monitor"
KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-localhost:9092} CLICKHOUSE_URL=http://localhost:8123 \
  "$PYTHON" src/monitoring/kafka_lag.py --interval 5 > "$LOG_DIR/lag.log" 2>&1 &
LAG_PID=$!

echo "    waiting for the streaming queries to start…"
for _ in $(seq 1 60); do
  if docker logs gdelt-gold-live 2>&1 | grep -q "\[progress\]"; then break; fi
  sleep 5
done

echo "==> [4/5] paced ingestion: $DATE at ${SLOT_SECONDS}s per 15-min slot"
if [[ "$DATE" == "follow" ]]; then
  S3_ENDPOINT_URL=http://localhost:4566 "$PYTHON" src/ingestion/gdelt_producer.py --follow
else
  S3_ENDPOINT_URL=http://localhost:4566 "$PYTHON" src/ingestion/gdelt_producer.py \
    --start-date "$DATE" --slot-seconds "$SLOT_SECONDS" --max-files "$MAX_SLOTS" \
    --skip-existing 2>&1 | tee "$LOG_DIR/ingest.log" | grep -E "events=|Total" || true
fi

echo "==> [5/5] draining ${DRAIN_SECONDS}s, then latency summary since $START_TS UTC"
sleep "$DRAIN_SECONDS"
docker logs gdelt-gold-live > "$LOG_DIR/gold.log" 2>&1 || true
docker logs gdelt-bursts-live > "$LOG_DIR/bursts.log" 2>&1 || true
docker exec gdelt-clickhouse clickhouse-client --query "
  SELECT record_type, count() AS revisions,
         round(quantile(0.5)(end_to_end_s), 1) AS e2e_p50_s,
         round(quantile(0.95)(end_to_end_s), 1) AS e2e_p95_s,
         round(quantile(0.5)(ingest_to_spark_s), 1) AS ingest_to_spark_p50_s,
         round(quantile(0.5)(spark_to_serving_s), 2) AS spark_to_serving_p50_s
  FROM gdelt.pipeline_latency
  WHERE inserted_at >= toDateTime64('$START_TS', 3, 'UTC')
  GROUP BY record_type ORDER BY record_type
  FORMAT PrettyCompactMonoBlock" | tee "$LOG_DIR/latency.txt"
echo "$START_TS" > "$LOG_DIR/start_ts"
echo "Logs: $LOG_DIR/  (KEEP_RUNNING=1 leaves gdelt-gold-live / gdelt-bursts-live up)"
