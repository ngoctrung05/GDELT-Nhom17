#!/usr/bin/env bash
# W10 scale-out experiment: the SAME Kafka backlog aggregated by the Gold job
# with 1, 2 and 4 executor pods (fresh checkpoints, suffixed tables, demo
# changelog topic — canonical tables and serving are never touched).
#
#   k8s/bin/exp-scaleout.sh
#   EXECUTORS_LIST="1 2 4" ONLY=country,category,geo,topic MAX_PER_TRIGGER=500000 \
#     k8s/bin/exp-scaleout.sh
#
# Output: docs/cluster/experiments/scaleout-<time>/results.md + raw logs.
# Stop the live jobs first (k8s/bin/pipeline.sh live-stop): 4 executors use
# the whole 8-vCPU cluster.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
BIN="$K8S_DIR/bin"
LIST=${EXECUTORS_LIST:-"1 2 4"}
ONLY=${ONLY:-country,category,geo,topic}
MAXPT=${MAX_PER_TRIGGER:-500000}
DIR="$ROOT_DIR/docs/cluster/experiments/scaleout-$(date +%Y%m%d-%H%M)"
mkdir -p "$DIR"
rows=()
base_s=""
for n in $LIST; do
  envs=(-e "GOLD_TABLE_SUFFIX=_scale$n" -e "GOLD_CHECKPOINT_BASE=$CHECKPOINT_BASE/exp/scale$n"
        -e "GOLD_TOPIC=gdelt-aggregates-demo" -e "GOLD_ONLY=$ONLY" -e "GOLD_MAX_PER_TRIGGER=$MAXPT")
  log "executors=$n: reset suffixed tables/checkpoints"
  "$BIN/spark-job.sh" -x 0 -n "scale$n-reset-$(date +%H%M%S)" "${envs[@]}" \
    streaming/window_aggregations.py --reset-only >/dev/null
  name="scale$n-run-$(date +%H%M%S)"
  log "executors=$n: run ($name)"
  "$BIN/spark-job.sh" -d -x "$n" -m 3g -n "$name" "${envs[@]}" streaming/window_aggregations.py
  ok=1; "$BIN/wait-job.sh" "$name" --quiet || ok=0
  kc logs "job/$name" > "$DIR/$name.log" 2>&1 || true
  if [[ "$ok" != 1 ]]; then
    rows+=("| $n | FAILED | — | — | — | — |"); log "executors=$n FAILED — see $DIR/$name.log"; continue
  fi
  start=$(kc get job "$name" -o jsonpath='{.status.startTime}')
  end=$(kc get job "$name" -o jsonpath='{.status.completionTime}')
  wall=$(( $(date -d "$end" +%s) - $(date -d "$start" +%s) ))
  # streaming work = longest per-query sum of trigger durations; source rows =
  # Σ input of the country query / 3 (granularity expansion)
  read -r proc src < <(python3 - "$DIR/$name.log" <<'PY'
import re, sys, collections
t = collections.Counter(); rows = 0
for line in open(sys.argv[1], errors="replace"):
    m = re.search(r"\[progress\] query=(\S+) batch=\d+ input=(\d+) .*trigger_ms=(\d+)", line)
    if m:
        t[m.group(1)] += int(m.group(3))
        if m.group(1).startswith("gdelt-gold-country"):
            rows += int(m.group(2)) // 3
print(round(max(t.values(), default=0) / 1000, 1), rows)
PY
)
  [[ -z "$base_s" ]] && base_s=$proc
  speed=$(python3 -c "print(round($base_s/$proc, 2) if $proc else 0)")
  rate=$(python3 -c "print(int($src/$proc) if $proc else 0)")
  rows+=("| $n | $wall | $proc | $speed | $src | $rate |")
  log "executors=$n wall=${wall}s processing=${proc}s speedup=${speed}x"
done
{
  echo "# Scale-out experiment — $(date -u +"%Y-%m-%d %H:%M UTC")"
  echo
  echo "Gold job (\`$ONLY\`) over the same Kafka backlog, \`maxOffsetsPerTrigger=$MAXPT\`,"
  echo "fresh checkpoints per run, target $TARGET. *Processing* = longest per-query sum of"
  echo "micro-batch durations (excludes pod scheduling / JVM start, included in *wall*)."
  echo
  echo "| Executors | Wall (s) | Processing (s) | Speedup vs first | Source events | Events/s |"
  echo "|---|---|---|---|---|---|"
  printf '%s\n' "${rows[@]}"
  echo
  echo "Logs: \`$(basename "$DIR")/*.log\`. Per-batch metrics: \`gdelt.stream_progress\` (ClickHouse)."
} > "$DIR/results.md"
python3 "$ROOT_DIR/src/common/report_vi.py" "$DIR/results.md"   # results.vi.md
cat "$DIR/results.md"
