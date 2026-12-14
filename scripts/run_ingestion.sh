#!/usr/bin/env bash
set -euo pipefail

# Ingest one UTC day of GDELT 2.0 (96 x 15-minute slots, Events + GKG):
# archive each file verbatim into the S3 raw zone, then publish its rows to
# Kafka (gdelt-events-raw / gdelt-gkg-raw).
#
#   ./scripts/run_ingestion.sh [YYYY-MM-DD | latest | follow]   (default: yesterday)
#     follow = live tail of lastupdate.txt (Ctrl-C to stop)
#
#   GDELT_FEEDS=events   -> one feed only (default events,gkg)
#   GDELT_ARCHIVE=0      -> skip raw archiving (Kafka only; e.g. storage stack down)
#   GDELT_MAX_FILES=N    -> only the first N slots of the day (quick samples)
#   S3_ENDPOINT_URL / S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY / S3_RAW_BUCKET
#                    -> raw-zone settings (defaults match docker-compose LocalStack)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"

DATE=${1:-$(date -d "yesterday" +%Y-%m-%d)}
BROKER=${KAFKA_BOOTSTRAP:-localhost:9092}
TOPIC=${KAFKA_TOPIC:-gdelt-events-raw}
GKG_TOPIC=${KAFKA_GKG_TOPIC:-gdelt-gkg-raw}
FEEDS=${GDELT_FEEDS:-events,gkg}
ARCHIVE=${GDELT_ARCHIVE:-1}
MAX_FILES=${GDELT_MAX_FILES:-0}

# Use project virtual environment if it exists, otherwise fall back to system python3
if [[ -x "$ROOT_DIR/.venv/bin/python3" ]]; then
  PYTHON="$ROOT_DIR/.venv/bin/python3"
else
  PYTHON="python3"
fi

ARCHIVE_FLAG=()
if [[ "$ARCHIVE" == "0" ]]; then
  ARCHIVE_FLAG=(--no-archive)
  echo "raw-zone archiving disabled (GDELT_ARCHIVE=0)"
else
  export S3_ENDPOINT_URL="${S3_ENDPOINT_URL:-http://localhost:4566}"
  export S3_ACCESS_KEY_ID="${S3_ACCESS_KEY_ID:-test}"
  export S3_SECRET_ACCESS_KEY="${S3_SECRET_ACCESS_KEY:-test}"
  export S3_RAW_BUCKET="${S3_RAW_BUCKET:-gdelt-raw}"
fi

if [[ "$DATE" == "latest" ]]; then
  SELECT=(--latest)
elif [[ "$DATE" == "follow" ]]; then
  SELECT=(--follow)
else
  SELECT=(--start-date "$DATE")
fi

echo "Ingesting GDELT 2.0 [$FEEDS] for $DATE -> raw zone + $TOPIC/$GKG_TOPIC (broker=$BROKER)"

$PYTHON "$ROOT_DIR/src/ingestion/gdelt_producer.py" \
  --bootstrap-servers "$BROKER" \
  --topic "$TOPIC" \
  --gkg-topic "$GKG_TOPIC" \
  --feeds "$FEEDS" \
  "${SELECT[@]}" \
  --max-files "$MAX_FILES" \
  "${ARCHIVE_FLAG[@]}"
