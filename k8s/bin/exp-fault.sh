#!/usr/bin/env bash
# W11 fault-injection experiment on the Gold job (country + category).
#
# A restartable run (fresh checkpoints, suffixed tables `_fault`, small
# micro-batches so it lasts several minutes) is attacked while it runs:
#   1. kill one EXECUTOR pod   -> Spark re-runs the lost tasks, asks K8s for a
#                                 replacement executor
#   2. kill the DRIVER pod     -> the Job starts a new driver pod, which resumes
#                                 from the last committed checkpoint (the
#                                 interrupted micro-batch is re-processed =
#                                 at-least-once replay)
#   3. (GKE, KILL_BROKER=1) kill a Kafka broker -> partitions fail over to
#                                 in-sync replicas (RF 3, min ISR 2)
# Then the result tables are reconciled against Silver: an EXACT match means no
# record was lost and replayed batches created no duplicates
# (effectively-exactly-once at rest via idempotent MERGE sinks).
#
#   k8s/bin/exp-fault.sh
#   EXECUTORS=2 KILL_EXECUTOR_AFTER=60 KILL_DRIVER_AFTER=90 KILL_BROKER=1 \
#   MAX_PER_TRIGGER=50000 k8s/bin/exp-fault.sh
#
# Output: docs/cluster/experiments/fault-<time>/report.md + driver logs.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
BIN="$K8S_DIR/bin"
EXEC=${EXECUTORS:-2}
T_EXEC=${KILL_EXECUTOR_AFTER:-60}
T_DRV=${KILL_DRIVER_AFTER:-90}
KILL_BROKER=${KILL_BROKER:-0}
MAXPT=${MAX_PER_TRIGGER:-50000}
DIR="$ROOT_DIR/docs/cluster/experiments/fault-$(date +%Y%m%d-%H%M)"
mkdir -p "$DIR"
envs=(-e GOLD_TABLE_SUFFIX=_fault -e "GOLD_CHECKPOINT_BASE=$CHECKPOINT_BASE/exp/fault"
      -e GOLD_TOPIC=gdelt-aggregates-demo -e GOLD_ONLY=country,category
      -e "GOLD_MAX_PER_TRIGGER=$MAXPT")
now() { date -u +"%Y-%m-%d %H:%M:%S"; }
events=()
note() { events+=("| $(now) | $* |"); log "$*"; }

log "Reset _fault tables and checkpoints"
"$BIN/spark-job.sh" -x 0 -n "fault-reset-$(date +%H%M%S)" "${envs[@]}" \
  streaming/window_aggregations.py --reset-only >/dev/null
NAME="fault-run-$(date +%H%M%S)"
"$BIN/spark-job.sh" -d -r 3 -x "$EXEC" -m 3g -n "$NAME" "${envs[@]}" streaming/window_aggregations.py
note "Job $NAME started ($EXEC executors, maxOffsetsPerTrigger=$MAXPT, backoffLimit=3)"

driver() { kc get pods -l "job-name=$NAME" --sort-by=.metadata.creationTimestamp \
             -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.phase}{"\n"}{end}' \
             | awk '$2=="Running"{p=$1} END{print p}'; }
log "Waiting for the first micro-batch"
for _ in $(seq 1 120); do
  d=$(driver); [[ -n "$d" ]] && kc logs "$d" 2>/dev/null | grep -q '^\[progress\]' && break
  sleep 5
done
note "First micro-batch committed (driver $(driver))"

sleep "$T_EXEC"
ex=$(kc get pods -l "spark-job=$NAME,spark-role=executor" -o name | head -1)
if [[ -n "$ex" ]]; then
  kc delete "$ex" --grace-period=0 --force >/dev/null 2>&1
  note "KILLED executor ${ex#pod/}"
else
  note "no executor pod found (SPARK_EXECUTORS=0?) — executor kill skipped"
fi

sleep "$T_DRV"
d=$(driver)
kc logs "$d" > "$DIR/driver-1-$d.log" 2>&1 || true
T_KILL=$(now)
kc delete pod "$d" --grace-period=0 --force >/dev/null 2>&1
note "KILLED driver $d (Job will start a new driver)"

if [[ "$KILL_BROKER" == "1" ]]; then
  sleep 60
  kc delete pod kafka-1 --grace-period=0 --force >/dev/null 2>&1
  note "KILLED Kafka broker kafka-1 (StatefulSet recreates it)"
fi

"$BIN/wait-job.sh" "$NAME" --quiet && note "Job completed" || note "Job FAILED"
d2=$(kc get pods -l "job-name=$NAME" --sort-by=.metadata.creationTimestamp -o name | tail -1)
kc logs "$d2" > "$DIR/driver-2-${d2#pod/}.log" 2>&1 || true

log "Recovery metrics from gdelt.stream_progress"
rec=$(kc exec clickhouse-0 -- clickhouse-client --query "
  SELECT round(dateDiff('millisecond', toDateTime64('$T_KILL', 3, 'UTC'), min(ts)) / 1000, 1)
  FROM gdelt.stream_progress
  WHERE query = 'gdelt-gold-country_fault' AND ts > toDateTime64('$T_KILL', 3, 'UTC')" 2>/dev/null || echo "n/a")
batches=$(kc exec clickhouse-0 -- clickhouse-client --format PrettyCompactMonoBlock --query "
  SELECT ts, batch_id, num_input_rows, trigger_ms
  FROM gdelt.stream_progress
  WHERE query = 'gdelt-gold-country_fault'
    AND ts BETWEEN toDateTime64('$T_KILL', 3, 'UTC') - INTERVAL 3 MINUTE
               AND toDateTime64('$T_KILL', 3, 'UTC') + INTERVAL 5 MINUTE
  ORDER BY ts" 2>/dev/null || echo "n/a")

# Replay evidence from the two driver logs: the last batch whose sink output
# driver 1 logged, and what driver 2 found in the checkpoint on restart.
d1log=$(ls "$DIR"/driver-1-*.log | head -1); d2log=$(ls "$DIR"/driver-2-*.log | head -1)
last1=$(grep -oE '^\[gold:country\] batch=[0-9]+' "$d1log" | tail -1 | grep -oE '[0-9]+$' || true)
resume2=$(grep -E '^\[gold:resume\] kind=country' "$d2log" | head -1 || true)
first2=$(grep -oE '^\[gold:country\] batch=[0-9]+' "$d2log" | head -1 | grep -oE '[0-9]+$' || true)

log "Reconciliation of the _fault tables against Silver"
VNAME="fault-validate-$(date +%H%M%S)"
"$BIN/spark-job.sh" -n "$VNAME" --sh \
  '/opt/gdelt/bin/submit.sh streaming/validate_gold.py --suffix _fault >/tmp/v.md 2>/tmp/run.log || { tail -40 /tmp/run.log; exit 1; }; echo "<<<GDELT-BEGIN>>>"; cat /tmp/v.md; echo "<<<GDELT-END>>>"' >/dev/null
kc logs "job/$VNAME" | extract_marked > "$DIR/validation.md"

{
  echo "# Fault-injection experiment — $(date -u +"%Y-%m-%d %H:%M UTC")"
  echo
  echo "Target \`$TARGET\`, Gold job \`$NAME\` (country + category, $EXEC executors,"
  echo "\`maxOffsetsPerTrigger=$MAXPT\`, Job backoffLimit 3, checkpoints \`$CHECKPOINT_BASE/exp/fault\`)."
  echo
  echo "## Timeline"
  echo
  echo "| UTC | Event |"; echo "|---|---|"
  printf '%s\n' "${events[@]}"
  echo
  echo "## Driver recovery"
  echo
  echo "First micro-batch committed after the driver kill: **${rec} s** later"
  echo "(new pod scheduling + JVM start + checkpoint restore + the re-processed batch)."
  echo
  echo "### Replay of the interrupted micro-batch (country query)"
  echo
  echo "| Evidence | Value |"; echo "|---|---|"
  echo "| Last batch whose sink output driver 1 logged | ${last1:-none} |"
  echo "| Checkpoint state seen by driver 2 at start | \`${resume2:-n/a}\` |"
  echo "| First batch driver 2 ran | ${first2:-n/a} |"
  echo
  echo "Spark writes \`offsets/N\` before running batch N and \`commits/N\` after its sink"
  echo "finished. \`replay=N\` means batch N was planned but not committed when the driver"
  echo "died, so the new driver re-ran it with the same Kafka offsets (**at-least-once**)."
  echo "If driver 1 had already logged batch N, its sink wrote that batch twice — the"
  echo "reconciliation below shows whether that produced duplicates."
  echo
  echo "Micro-batches around the kill (\`gdelt.stream_progress\`, query gdelt-gold-country_fault;"
  echo "an interrupted batch emits no progress event, the re-run emits one):"
  echo
  echo '```'; echo "$batches"; echo '```'
  echo
  echo "## Correctness after the faults"
  echo
  echo "If every row below says OK / EXACT / MATCHES, no event was lost and the"
  echo "re-processed batches produced no duplicate counts (idempotent MERGE sinks)."
  echo
  cat "$DIR/validation.md"
} > "$DIR/report.md"
python3 "$ROOT_DIR/src/common/report_vi.py" "$DIR/report.md"   # report.vi.md
log "Report: $DIR/report.md"
