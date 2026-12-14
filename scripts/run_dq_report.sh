#!/usr/bin/env bash
set -euo pipefail

# Generate docs/data_quality_report.md:
#   1. raw-zone inventory        (host python + boto3 against LocalStack S3)
#   2. silver DQ section         (Spark SQL against the Iceberg tables)
#   3. merge                     (report_merge.py)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

PYTHON=".venv/bin/python3"
[[ -x "$PYTHON" ]] || PYTHON="python3"

S3_ENDPOINT_URL="${S3_ENDPOINT_URL:-http://localhost:4566}" \
S3_ACCESS_KEY_ID="${S3_ACCESS_KEY_ID:-test}" \
S3_SECRET_ACCESS_KEY="${S3_SECRET_ACCESS_KEY:-test}" \
S3_RAW_BUCKET="${S3_RAW_BUCKET:-gdelt-raw}" \
  "$PYTHON" src/storage/raw_inventory.py --out docs/.dq_raw.md

docker compose build spark >/dev/null
# The container user cannot write into the bind-mounted repo (different uid),
# so the job writes to /tmp inside the container and we capture it via stdout
# (spark logs go to stderr and won't pollute the file).
docker compose run --rm --no-deps spark \
  sh -c "spark-submit /workspace/src/silver/dq_report.py --out /tmp/dq_silver.md \
         && cat /tmp/dq_silver.md" > docs/.dq_silver.md

"$PYTHON" src/silver/report_merge.py \
  --raw docs/.dq_raw.md \
  --silver docs/.dq_silver.md \
  --out docs/data_quality_report.md

echo "Report: docs/data_quality_report.md"
