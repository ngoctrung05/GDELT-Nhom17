#!/usr/bin/env bash
set -euo pipefail

# Burst detection + rising topics over the Gold windows (Spark container).
#   ./scripts/run_bursts.sh --all --top 15     # score every window, print answer
#   ./scripts/run_bursts.sh --latest --top 15  # newest window per granularity
#   ./scripts/run_bursts.sh --follow           # live: re-score windows the Gold
#                                              # changelog touches (Ctrl-C to stop)
# Env: BURST_MIN_COUNT (0 = per-granularity 5/10/30), BURST_Z (3.0), BURST_LIFT (3.0),
#      BURST_BASELINE_15M/1H/24H (96/168/28 windows).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

docker compose build spark >/dev/null
docker compose run --rm --no-deps spark spark-submit \
  --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-3g}" \
  /workspace/src/analytics/burst_detection.py "$@"
