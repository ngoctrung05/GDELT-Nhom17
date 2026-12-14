#!/usr/bin/env bash
set -euo pipefail

# Run the Gold streaming aggregation job (Kafka raw -> windowed Iceberg +
# gdelt-aggregates-gold). Default: drain the topic once and exit.
#   ./scripts/run_streaming.sh                       # --once, watermark 48h
#   ./scripts/run_streaming.sh --stream --interval 15
#   GOLD_WATERMARK="15 minutes" GOLD_GROUP_PREFIX=gdelt-gold-wm15 \
#     ./scripts/run_streaming.sh                     # isolated watermark-sensitivity run
# Env: GOLD_WATERMARK, GOLD_MAX_PER_TRIGGER, GOLD_GROUP_PREFIX,
#      GOLD_CHECKPOINT_BASE, STREAM_STARTING_OFFSETS.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

echo "Building gdelt-spark image (cached after first run)…"
docker compose build spark >/dev/null

docker compose run --rm --no-deps spark spark-submit \
  --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-3g}" \
  /workspace/src/streaming/window_aggregations.py "$@"
