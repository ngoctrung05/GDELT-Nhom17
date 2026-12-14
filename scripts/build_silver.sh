#!/usr/bin/env bash
set -euo pipefail

# Build/refresh the Iceberg Silver layer from the gdelt-events-raw Kafka topic.
# Runs inside the gdelt-spark compose service (Spark 3.5.5 + Iceberg + Kafka jars).
# Extra args pass to silver_job.py (e.g. --stream --interval 60 for W5 tails).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

echo "Building gdelt-spark image (cached after first run)…"
docker compose build spark

echo "Running Silver build (Kafka -> Iceberg)…"
docker compose run --rm --no-deps spark \
  spark-submit \
    --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-2g}" \
    /workspace/src/silver/silver_job.py \
    --bootstrap "${KAFKA_BOOTSTRAP_INTERNAL:-kafka:29092}" \
    --topic "${KAFKA_TOPIC:-gdelt-events-raw}" \
    "$@"

echo "Done. Query it via scripts/run_dq_report.sh or spark-sql inside the container."
