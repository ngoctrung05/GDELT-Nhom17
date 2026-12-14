#!/usr/bin/env bash
# One-screen health check: pods, jobs, disks, Kafka topic sizes, serving rows.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
log "Pods";  kc get pods -o wide
log "Jobs";  kc get jobs --sort-by=.metadata.creationTimestamp 2>/dev/null | tail -15
log "Volumes"; kc get pvc
log "Kafka topics (messages = sum of partition end offsets)"
for t in gdelt-events-raw gdelt-gkg-raw gdelt-aggregates-gold gdelt-bursts; do
  n=$(kc exec kafka-0 -- /opt/kafka/bin/kafka-run-class.sh org.apache.kafka.tools.GetOffsetShell \
        --bootstrap-server localhost:9092 --topic "$t" --time -1 2>/dev/null | awk -F: '{s+=$3} END{print s+0}')
  printf '  %-24s %s\n' "$t" "$n"
done
log "ClickHouse serving tables"
kc exec clickhouse-0 -- clickhouse-client --format PrettyCompactMonoBlock --query "
  SELECT table, sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
  FROM system.parts WHERE database = 'gdelt' AND active GROUP BY table ORDER BY table" 2>/dev/null \
  || echo "  (ClickHouse not ready)"
