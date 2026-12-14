#!/usr/bin/env bash
set -euo pipefail

# Week 4 end-to-end demo:
#   GDELT -> raw zone (S3) + Kafka -> Spark -> Iceberg Silver -> DQ report
#
# Usage: scripts/demo_week4.sh [YYYY-MM-DD ...]   (default: 2024-01-01 2024-01-02)
# Idempotent: raw archive is write-once, Silver MERGE dedups, so re-running
# the demo on the same dates is safe and demonstrates the dedup path.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

DATES=("$@")
if [[ ${#DATES[@]} -eq 0 ]]; then
  DATES=(2024-01-01 2024-01-02)
fi

echo "==> [1/5] Starting storage stack (Kafka, S3, lake catalog)…"
docker compose up -d kafka s3 lake-catalog
# Bucket bootstrap runs as a LocalStack ready-hook; wait for the S3 API.
for i in $(seq 1 60); do
  if curl -fsS http://localhost:4566/_localstack/health >/dev/null 2>&1; then break; fi
  sleep 2
done
docker compose ps

echo "==> [2/5] Ensuring Kafka topics…"
"$SCRIPT_DIR/create_topics.sh" >/dev/null
echo "topics ready"

echo "==> [3/5] Ingesting GDELT days (raw archive + Kafka): ${DATES[*]}"
for D in "${DATES[@]}"; do
  "$SCRIPT_DIR/run_ingestion.sh" "$D"
done

echo "==> [4/5] Building Silver (Kafka -> Iceberg)…"
"$SCRIPT_DIR/build_silver.sh"

echo "==> [5/5] Generating data-quality report…"
"$SCRIPT_DIR/run_dq_report.sh"

echo
echo "Week-4 demo complete. See docs/data_quality_report.md"
echo "Raw objects:  aws --endpoint-url http://localhost:4566 --no-sign-request s3 ls s3://gdelt-raw --recursive"
