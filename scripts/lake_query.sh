#!/usr/bin/env bash
set -euo pipefail

# Ad-hoc Spark SQL over the Iceberg lake (docker-compose stack).
#   ./scripts/lake_query.sh "SHOW TABLES IN lake.gold" "SELECT count(*) FROM lake.silver.gdelt_events"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

docker compose run --rm --no-deps spark spark-submit \
  /workspace/src/tools/lake_query.py "$@" 2>/dev/null
