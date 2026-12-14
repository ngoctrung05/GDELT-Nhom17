#!/usr/bin/env bash
set -euo pipefail

# Generate docs/analytics_report.md (W6/W7): Spark validation over Iceberg
# (topic/geo reconciliation, independent burst recomputation, rising-topics
# answer) + ClickHouse serving checks + live latency/throughput.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

docker compose build spark >/dev/null
docker compose run --rm --no-deps spark \
  spark-submit --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-3g}" \
  /workspace/src/analytics/validate_w6.py > docs/.w6_validate.md

PYTHON=".venv/bin/python3"; [[ -x "$PYTHON" ]] || PYTHON="python3"
"$PYTHON" src/analytics/report_w6.py
