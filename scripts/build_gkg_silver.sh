#!/usr/bin/env bash
set -euo pipefail

# Build/refresh the GKG Silver table (lake.silver.gdelt_gkg) from the
# gdelt-gkg-raw topic. Incremental (checkpointed); --rebuild re-materializes,
# --stream --interval N keeps it running.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

docker compose build spark >/dev/null
docker compose run --rm --no-deps spark spark-submit \
  --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY:-3g}" \
  /workspace/src/silver/gkg_silver_job.py "$@"
