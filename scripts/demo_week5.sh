#!/usr/bin/env bash
set -euo pipefail

# Week 5 end-to-end demo: Kafka backlog -> Gold window aggregates ->
# Iceberg + ClickHouse serving tables.
# Usage: ./scripts/demo_week5.sh [INGEST_DATE_1 INGEST_DATE_2]
# Ingestion is skipped when the raw topic already holds messages.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

DATE1=${1:-2024-01-01}
DATE2=${2:-2024-01-02}
BROKER=${KAFKA_BOOTSTRAP:-localhost:9092}
CONTAINER=${KAFKA_CONTAINER:-gdelt-kafka}

echo "==> [1/5] Stack + topics"
docker compose up -d
./scripts/create_topics.sh >/dev/null

MSG_COUNT=$(docker exec "$CONTAINER" /opt/kafka/bin/kafka-run-class.sh \
  org.apache.kafka.tools.GetOffsetShell --broker-list localhost:9092 \
  --topic gdelt-events-raw --time -1 2>/dev/null \
  | awk -F: '{s+=$3} END {print s+0}')
if [[ "$MSG_COUNT" -gt 0 ]]; then
  echo "==> [2/5] gdelt-events-raw already holds ${MSG_COUNT} messages — ingest skipped"
else
  echo "==> [2/5] Ingest ${DATE1} and ${DATE2}"
  ./scripts/run_ingestion.sh "$DATE1"
  ./scripts/run_ingestion.sh "$DATE2"
fi

echo "==> [3/5] Silver build (idempotent; expect new=0 on repeat runs)"
./scripts/build_silver.sh

echo "==> [4/5] Gold: streaming drain (48h watermark) then batch backfill"
echo "    availableNow advances the watermark at exhaustion, so the"
echo "    one-shot streaming run emits every window INCLUDING the tail;"
echo "    --backfill (batch Kafka read, no watermark) re-lands the same"
echo "    aggregates through the same idempotent sinks — stream == backfill"
echo "    is the cross-check, and backfill stays the continuous-mode tail"
echo "    finalizer."
./scripts/run_streaming.sh
./scripts/run_streaming.sh --backfill

echo "==> [5/5] ClickHouse serving check"
sleep 5   # give the Kafka engine consumer a flush interval
docker exec gdelt-clickhouse clickhouse-client --query \
  "SELECT 'country', granularity, countDistinct(window_start) FROM gdelt.gold_country_agg GROUP BY 1,2 ORDER BY 2" || true
docker exec gdelt-clickhouse clickhouse-client --query \
  "SELECT 'category', granularity, countDistinct(window_start) FROM gdelt.gold_category_agg GROUP BY 1,2 ORDER BY 2" || true

echo "Demo complete. Full validation: ./scripts/run_streaming_validation.sh"
