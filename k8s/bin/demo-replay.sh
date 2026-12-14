#!/usr/bin/env bash
# Recorded replay demo (T2 + F4): paced replay of two days not yet in Kafka,
# then -- while it runs -- kill the ClickHouse pod and show the serving layer
# recovers with no data loss. Every step is timestamped for the report.
#
#   k8s/bin/demo-replay.sh [START END] [F4_DELAY_SECONDS]
#
# Prereq: k8s/bin/pipeline.sh live-start --no-follow (gold-live/bursts-live
# running), port-forward for Grafana. Log copy: docs/cluster/.demo-replay.log
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
START="${1:-2024-02-26}"; END="${2:-2024-02-27}"; F4_DELAY="${3:-1200}"
NS=gdelt
LOG="$ROOT_DIR/docs/cluster/.demo-replay.log"
exec > >(tee -a "$LOG") 2>&1

ts() { date -u +"%Y-%m-%d %H:%M:%S UTC"; }
say() { printf '\n\033[1;36m[%s] %s\033[0m\n' "$(ts)" "$*"; }
# TSV, not ch.sh: its Pretty format prefixes a row number that would leak into the count.
count() {
  kubectl -n $NS exec clickhouse-0 -- clickhouse-client --format TSV \
    --query "SELECT count() FROM gdelt.gold_country_agg FINAL"
}
pod_uid() { kubectl -n $NS get pod clickhouse-0 -o jsonpath='{.metadata.uid}' 2>/dev/null || true; }
pod_ready() {
  [ "$(kubectl -n $NS get pod clickhouse-0 -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null || true)" = true ]
}

say "Live jobs:"; kubectl -n $NS get pods | grep -E 'gold-live|bursts-live' || true
say "Starting paced replay $START..$END (20 s per 15-min slot)"
"$SCRIPT_DIR/ingest-job.sh" -d -n demo --start-date "$START" --end-date "$END" \
  --slot-seconds 20 --skip-existing

say "Waiting $F4_DELAY s before the ClickHouse fault (F4)"
sleep "$F4_DELAY"
kubectl -n $NS logs job/demo --tail=2 || true

say "F4: rows in gold_country_agg BEFORE"; BEFORE=$(count); echo "$BEFORE"
say "F4: deleting pod clickhouse-0 (simulated serving-layer crash)"
OLD_UID=$(pod_uid)
T_KILL=$(date +%s)
kubectl -n $NS delete pod clickhouse-0 --wait=false
# The old pod stays Ready while it terminates: wait for a NEW pod (other uid).
until NEW_UID=$(pod_uid); [ -n "$NEW_UID" ] && [ "$NEW_UID" != "$OLD_UID" ] && pod_ready; do
  kubectl -n $NS get pod clickhouse-0 --no-headers 2>/dev/null || true; sleep 2
done
T_READY=$(date +%s)
say "F4: clickhouse-0 Ready again after $((T_READY - T_KILL)) s"
until AFTER=$(count 2>/dev/null) && [ -n "$AFTER" ]; do sleep 3; done
T_QUERY=$(date +%s)
say "F4: rows AFTER = $AFTER (before $BEFORE); queries OK $((T_QUERY - T_KILL)) s after the kill"
sleep 120
say "F4: rows 2 min later = $(count) (consumers caught up from Kafka)"
echo "NOTE: restart k8s/bin/port-forward.sh if Grafana stays on 'No data'."

say "Waiting for the replay job to finish"
kubectl -n $NS wait --for=condition=complete job/demo --timeout=2h
kubectl -n $NS logs job/demo --tail=3 || true
sleep 180
say "Replay done. Latest windows in ClickHouse:"
"$SCRIPT_DIR/ch.sh" "SELECT granularity, max(window_start) FROM gdelt.gold_country_agg FINAL GROUP BY granularity"
say "Demo finished. Log: $LOG"
