#!/usr/bin/env bash
# Generate the evidence reports from the data IN THE CLUSTER into docs/cluster/:
#   data_quality_report.md   raw-zone inventory + Silver (events, GKG) DQ
#   gold_validation.md       Events Gold <-> Silver reconciliation (W5 check)
#   analytics_report.md      topic/geo reconciliation, burst recomputation,
#                            rising topics, serving checks, live latency
#
#   k8s/bin/reports.sh [dq|gold|analytics|all] [--no-silver]   (default all)
#
# Silver is refreshed first (pipeline.sh silver): Gold may already contain
# records that arrived through the live/replay stream, and a reconciliation
# against a stale Silver would report a false MISMATCH. --no-silver skips it.
#
# Spark/ingest jobs print each Markdown section between marker lines; the
# report assembly runs locally with python3 (stdlib only) and reads
# ClickHouse through a temporary port-forward.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl python3 curl
BIN="$K8S_DIR/bin"
OUT="$ROOT_DIR/docs/cluster"
mkdir -p "$OUT"
WHAT=all; REFRESH=1
for a in "$@"; do
  case "$a" in
    --no-silver) REFRESH=0 ;;
    dq|gold|analytics|all) WHAT=$a ;;
    *) echo "unknown argument: $a" >&2; exit 1 ;;
  esac
done
B='echo "<<<GDELT-BEGIN>>>"'; E='echo "<<<GDELT-END>>>"'

# run a Spark/ingest job that prints marked Markdown; save it to $2
marked_spark() {  # name, out-file, shell command
  "$BIN/spark-job.sh" -n "$1" --sh "$3" >/dev/null || { kc logs "job/$1" | tail -40; exit 1; }
  kc logs "job/$1" | extract_marked > "$2"
}
marked_ingest() {
  "$BIN/ingest-job.sh" -n "$1" --sh "$3" >/dev/null || { kc logs "job/$1" | tail -40; exit 1; }
  kc logs "job/$1" | extract_marked > "$2"
}
SUB=/opt/gdelt/bin/submit.sh
ts=$(date +%m%d-%H%M%S)

if [[ "$REFRESH" == "1" ]]; then
  log "Refreshing Silver (events + GKG) so reconciliation compares like with like"
  "$BIN/pipeline.sh" silver >/dev/null
fi

if [[ "$WHAT" == "dq" || "$WHAT" == "all" ]]; then
  log "Data-quality report"
  marked_ingest "rep-inventory-$ts" "$OUT/.dq_raw.md" \
    "python /app/src/storage/raw_inventory.py --out /tmp/inv.md >/dev/null && $B && cat /tmp/inv.md && $E"
  marked_spark "rep-dq-$ts" "$OUT/.dq_silver.md" \
    "$SUB silver/dq_report.py --out /tmp/dq.md >/tmp/run.log 2>&1 || { tail -50 /tmp/run.log; exit 1; }; $B; cat /tmp/dq.md; $E"
  python3 "$ROOT_DIR/src/silver/report_merge.py" --raw "$OUT/.dq_raw.md" \
    --silver "$OUT/.dq_silver.md" --out "$OUT/data_quality_report.md"
fi

if [[ "$WHAT" == "gold" || "$WHAT" == "all" ]]; then
  log "Gold <-> Silver reconciliation"
  marked_spark "rep-gold-$ts" "$OUT/gold_validation.md" \
    "$SUB streaming/validate_gold.py >/tmp/v.md 2>/tmp/run.log || { tail -50 /tmp/run.log; exit 1; }; $B; cat /tmp/v.md; $E"
fi

if [[ "$WHAT" == "analytics" || "$WHAT" == "all" ]]; then
  log "W6/W7 analytics report"
  marked_spark "rep-w6-$ts" "$OUT/.w6_validate.md" \
    "$SUB analytics/validate_w6.py >/tmp/v.md 2>/tmp/run.log || { tail -50 /tmp/run.log; exit 1; }; $B; cat /tmp/v.md; $E"
  kc port-forward svc/clickhouse 18123:8123 >/dev/null 2>&1 &
  PF=$!; trap 'kill $PF 2>/dev/null || true' EXIT
  for _ in $(seq 1 20); do curl -s localhost:18123/ping >/dev/null && break; sleep 1; done
  CLICKHOUSE_URL=http://localhost:18123 CLICKHOUSE_USER=gdelt \
  CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-gdelt}" \
    python3 "$ROOT_DIR/src/analytics/report_w6.py" --validate "$OUT/.w6_validate.md" \
      --start-ts "$OUT/live_start_ts" --out "$OUT/analytics_report.md"
fi
python3 "$ROOT_DIR/src/common/report_vi.py" "$OUT"/*.md   # <name>.vi.md copies
log "Reports in $OUT/"
ls -1 "$OUT"/*.md
