#!/usr/bin/env bash
# Re-apply docker/clickhouse/init/*.sql on the running ClickHouse pod.
#   k8s/bin/apply-clickhouse-schema.sh           CREATE ... IF NOT EXISTS only
#   k8s/bin/apply-clickhouse-schema.sh --reset   drop db gdelt, rewind the Kafka
#        consumer groups, recreate everything (schema changes; the Gold/burst
#        topics are upsert changelogs, so re-reading them rebuilds the tables)
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
if [[ "${1:-}" == "--reset" ]]; then
  log "Dropping database gdelt"
  kc exec clickhouse-0 -- clickhouse-client --query "DROP DATABASE IF EXISTS gdelt SYNC"
  for gt in clickhouse-gold:gdelt-aggregates-gold clickhouse-bursts:gdelt-bursts; do
    g=${gt%%:*}; t=${gt##*:}
    for _ in 1 2 3 4 5 6; do
      if kc exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
           --group "$g" --topic "$t" --reset-offsets --to-earliest --execute >/dev/null 2>&1; then
        echo "  rewound $g on $t"; break
      fi
      sleep 5
    done
  done
fi
for f in "$ROOT_DIR"/docker/clickhouse/init/*.sql; do
  log "Applying $(basename "$f")"
  kc exec -i clickhouse-0 -- clickhouse-client --multiquery < "$f"
done
kc exec clickhouse-0 -- clickhouse-client --query "SHOW TABLES FROM gdelt"
