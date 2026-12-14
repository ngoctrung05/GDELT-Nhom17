#!/usr/bin/env bash
set -euo pipefail

# Generate docs/streaming_report.md — the Week 5 streaming validation and
# tuning evidence:
#   1. canonical Gold: streaming replay + batch backfill -> .w5_canonical.log
#   2. watermark sensitivity: same replay under a 15-minute watermark
#      -> _wm15 tables (one-shot replay => no cross-batch lateness;
#      the drop-to-zero result is itself the finding, see report)
#   3. throughput sweep: maxOffsetsPerTrigger in {25k, 100k, 500k}
#   4. Gold<->Silver reconciliation (validate_gold.py), incl. wm15 comparison
#   5. ClickHouse serving row counts
# All experimental runs write to suffixed tables + the demo Kafka topic, so
# canonical Gold tables/topic are never churned.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

# The W5 evidence is about the Events aggregates (country, category); the
# W6 geo/topic queries are validated by scripts/run_analytics_report.sh and
# would only multiply this chain's runtime.
export GOLD_ONLY=${GOLD_ONLY_EXPERIMENTS:-country,category}

echo "==> [1/5] Canonical Gold: streaming replay (48h watermark) + batch backfill"
# Wipe the dedicated checkpoint dir FIRST: a leftover checkpoint from a
# previous chain run lets the replay resume at the topic end and emit 0
# rows (measured) — fresh checkpoints make the replay actually replay.
# Sinks are idempotent, so re-emitting identical revisions is safe; the
# operator-facing checkpoints under /opt/spark/checkpoints/{country,
# category} stay untouched for the W11 kill/resume experiments.
docker compose run --rm --no-deps spark \
  sh -c 'rm -rf /opt/spark/checkpoints/canonical' >/dev/null 2>&1
GOLD_CHECKPOINT_BASE=/opt/spark/checkpoints/canonical \
GOLD_GROUP_PREFIX=gdelt-gold-canonical \
  ./scripts/run_streaming.sh > docs/.w5_canonical.log 2>&1
./scripts/run_streaming.sh --backfill >> docs/.w5_canonical.log 2>&1
docker compose run --rm --no-deps spark \
  sh -c 'rm -rf /opt/spark/checkpoints/canonical' >/dev/null 2>&1

echo "==> [2/5] 15-minute watermark run (watermark sensitivity)"
docker compose run --rm --no-deps spark sh -c \
  'rm -rf /opt/spark/checkpoints/wm15 /opt/spark/checkpoints/tune*' >/dev/null 2>&1
GOLD_WATERMARK="15 minutes" GOLD_GROUP_PREFIX=gdelt-gold-wm15 \
GOLD_CHECKPOINT_BASE=/opt/spark/checkpoints/wm15 \
  ./scripts/run_streaming.sh --gold-topic gdelt-aggregates-demo \
  --table-suffix _wm15 > docs/.w5_wm15.log 2>&1

echo "==> [3/5] Throughput sweep (maxOffsetsPerTrigger)"
for cap in 25000 100000 500000; do
  GOLD_MAX_PER_TRIGGER="$cap" GOLD_GROUP_PREFIX="gdelt-gold-tune${cap}" \
  GOLD_CHECKPOINT_BASE="/opt/spark/checkpoints/tune${cap}" \
    ./scripts/run_streaming.sh --gold-topic gdelt-aggregates-demo \
    --table-suffix "_tune${cap}" > "docs/.w5_tune${cap}.log" 2>&1
done

echo "==> [4/5] Reconciliation validation"
docker compose build spark >/dev/null
docker compose run --rm --no-deps spark \
  spark-submit /workspace/src/streaming/validate_gold.py \
    --compare-suffix _wm15 > docs/.w5_validate.md

echo "==> [5/5] Assembling report"
PYTHON=".venv/bin/python3"
[[ -x "$PYTHON" ]] || PYTHON="python3"
"$PYTHON" src/streaming/report_week5.py

echo "Report: docs/streaming_report.md"
