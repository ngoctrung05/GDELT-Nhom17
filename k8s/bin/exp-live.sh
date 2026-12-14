#!/usr/bin/env bash
# L1: live run on real GDELT updates, unattended, pausing the cluster at the end.
#
#   k8s/bin/exp-live.sh [--start-date D] [--minutes N] [--no-pause]
#
# 1. loads the last days up to now (burst baselines need history: 16 x 15 min,
#    12 x 1 h, 3 x 24 h windows), 2. starts the live follower and waits until Gold
#    and bursts caught up, 3. measures the live run for N minutes,
# 4. stops ingestion and lets Gold drain, 5. reports, 6. pauses the cluster.
#
# Prereq: pipeline.sh live-start --no-follow. Never replay older data afterwards:
# the watermark has moved to the current date.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
need kubectl python3 curl
BIN="$K8S_DIR/bin"; OUT="$ROOT_DIR/docs/cluster"
FROM=$(date -u -d '3 days ago' +%F); MINUTES=120; PAUSE=1
while [[ $# -gt 0 ]]; do
  case "$1" in
    --start-date) FROM=$2; shift 2 ;;
    --minutes) MINUTES=$2; shift 2 ;;
    --no-pause) PAUSE=0; shift ;;
    *) echo "unknown argument: $1" >&2; exit 1 ;;
  esac
done
say() { log "$(date '+%H:%M:%S') $*"; }
q() { kc exec clickhouse-0 -- clickhouse-client --format TSV --query "$1" 2>/dev/null || true; }

for j in gold-live bursts-live; do
  [[ "$(kc get job "$j" -o jsonpath='{.status.active}' 2>/dev/null)" == 1 ]] \
    || { echo "job $j is not running: k8s/bin/pipeline.sh live-start --no-follow" >&2; exit 1; }
done
finish() {
  if [[ "$PAUSE" == 1 ]]; then say "Pausing the cluster"; "$K8S_DIR/gke/pause.sh" || say "PAUSE FAILED - run k8s/gke/pause.sh"; fi
}
trap finish EXIT

# Last slot with data in a producer log, as "YYYY-MM-DD HH:MM" / its publish time (epoch).
last_line() { grep -E ': events=[1-9][0-9]* gkg=[1-9]' | tail -1; }
slot_of() { sed -E 's/.* ([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})00: .*/\1-\2-\3 \4:\5/'; }
time_of() { date -u -d "$(cut -c1-19 <<<"$1")" +%s; }

# Wait until every query ran a batch that STARTED after the last publish (so it
# saw all offsets) and the newest windows reached that slot.
drain() {  # slot, publish-epoch, max-minutes
  local slot=$1 pub=$2 end=$(( $(date +%s) + $3 * 60 )) n w
  while (( $(date +%s) < end )); do
    n=$(q "SELECT uniqExact(query) FROM gdelt.stream_progress WHERE query LIKE 'gdelt-gold-%'
           AND query IN ('gdelt-gold-country','gdelt-gold-category','gdelt-gold-geo','gdelt-gold-topic')
           AND toUnixTimestamp(ts) - trigger_ms / 1000 >= $pub - 3")
    w=$(q "SELECT least((SELECT max(window_start) FROM gdelt.gold_country_agg WHERE granularity='15m'),
                        (SELECT max(window_start) FROM gdelt.gold_topic_agg WHERE granularity='15m'),
                        (SELECT max(window_start) FROM gdelt.burst_scores WHERE granularity='15m' AND subject_type='theme'))")
    say "drain: target $slot, slowest aggregate at ${w:0:16}, queries done ${n:-?}/4"
    if [[ "$n" == 4 && ! "${w:0:16}" < "$slot" ]]; then sleep 60; return 0; fi
    sleep 60
  done
  say "WARNING: not fully drained after $3 min (a reconciliation may show a gap)"
}

history() {  # sets L = last producer line with both feeds
  local job="live-history-$(date +%m%d-%H%M%S)"
  # Never request a slot before it is published: the CDN caches the 404 for an
  # hour and the follower would then miss the real file.
  local newest=""; until newest=$(newest_slot); [[ -n "$newest" ]]; do sleep 10; done
  local n=$(( ($(date -u -d "$newest" +%s) - $(date -u -d "$1" +%s)) / 900 + 1 ))
  "$BIN/ingest-job.sh" -n "$job" --start-date "$1" --end-date "$(date -u +%F)" --max-files "$n" \
    --skip-existing >/dev/null
  kc logs "job/$job" | grep -F 'Total:' || true
  local new; new=$(kc logs "job/$job" | last_line || true)
  [[ -z "$new" ]] || L=$new
}
newest_slot() {
  curl -sf -m 20 https://data.gdeltproject.org/gdeltv2/lastupdate.txt \
    | sed -nE 's#.*/([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})00\.export.*#\1-\2-\3 \4:\5#p' || true
}

say "1/6 Loading $FROM .. now as burst history (slots not published yet are skipped)"
L=""; history "$FROM"
[[ -n "$L" ]] || { echo "no slot was loaded" >&2; exit 1; }
# Hand over to the follower without a gap or a duplicate: it starts at the newest
# published slot, so start it when exactly ONE slot is newer than the last loaded.
# (A slot published twice would inflate event_count; only distinct_events is exact.)
while :; do
  N=$(newest_slot); S=$(slot_of <<<"$L")
  ahead=0
  if [[ -n "$N" ]]; then ahead=$(( ($(date -u -d "$N" +%s) - $(date -u -d "$S" +%s)) / 900 )); fi
  if (( ahead == 1 )); then break; fi
  if (( ahead > 1 )); then say "loaded to $S, GDELT is at $N: loading the rest"; history "$(date -u -d "$S" +%F)"; fi
  sleep 30
done
say "2/6 Follower starts at $N; waiting for Gold and bursts to catch up"
kc scale deployment/ingest-follow --replicas=1
drain "$S" "$(time_of "$L")" 60

say "3/6 Measuring the live run for $MINUTES min"
date -u +"%Y-%m-%d %H:%M:%S" > "$OUT/live_start_ts"
for ((i = MINUTES; i > 0; i -= 10)); do
  sleep $(( (i < 10 ? i : 10) * 60 ))
  say "live: newest window $(q "SELECT max(window_start) FROM gdelt.gold_country_agg WHERE granularity='15m'")"
done

say "4/6 Stopping ingestion, draining Gold"
# Stop right after a slot was completed (the next is 15 min away): a slot landing
# during the shutdown would reach Silver but not Gold, a false MISMATCH.
for _ in $(seq 1 40); do
  C=$(kc logs deployment/ingest-follow --tail=-1 | grep -F 'follow: caught up' | tail -1 || true)
  if [[ -n "$C" ]] && (( $(date +%s) - $(time_of "$C") < 300 )); then break; fi
  sleep 30
done
L=$(kc logs deployment/ingest-follow --tail=-1 | last_line || true)
kc scale deployment/ingest-follow --replicas=0
if [[ -n "$L" ]]; then drain "$(slot_of <<<"$L")" "$(time_of "$L")" 30; else say "WARNING: no live slot was ingested"; fi
"$BIN/pipeline.sh" live-stop

say "5/6 Reports"
"$BIN/reports.sh" || say "REPORTS FAILED - rerun k8s/bin/reports.sh after resume"
say "6/6 Done"
