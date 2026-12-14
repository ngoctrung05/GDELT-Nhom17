#!/usr/bin/env bash
set -euo pipefail

# (Re)apply the ClickHouse serving schema (docker/clickhouse/init/*.sql).
#   ./scripts/apply_clickhouse_schema.sh           # CREATE ... IF NOT EXISTS only
#   ./scripts/apply_clickhouse_schema.sh --reset   # drop database gdelt, rewind the
#        Kafka consumer groups to earliest and recreate everything — required for
#        schema changes (Kafka-engine tables cannot be ALTERed). The Gold/burst
#        topics are upsert changelogs, so re-reading them rebuilds every table.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$ROOT_DIR"

CH=${CLICKHOUSE_CONTAINER:-gdelt-clickhouse}
KAFKA=${KAFKA_CONTAINER:-gdelt-kafka}
GROUPS_TO_RESET=(clickhouse-gold:gdelt-aggregates-gold clickhouse-bursts:gdelt-bursts)

if [[ "${1:-}" == "--reset" ]]; then
  echo "Dropping database gdelt…"
  docker exec "$CH" clickhouse-client --query "DROP DATABASE IF EXISTS gdelt SYNC"
  for gt in "${GROUPS_TO_RESET[@]}"; do
    group=${gt%%:*}; topic=${gt##*:}
    # Consumers leave the group when their Kafka-engine table is dropped;
    # retry briefly while the group coordinator notices.
    for _ in 1 2 3 4 5 6; do
      if docker exec "$KAFKA" /opt/kafka/bin/kafka-consumer-groups.sh \
           --bootstrap-server localhost:9092 --group "$group" --topic "$topic" \
           --reset-offsets --to-earliest --execute >/dev/null 2>&1; then
        echo "  rewound $group on $topic"; break
      fi
      sleep 5
    done
  done
fi

for f in docker/clickhouse/init/*.sql; do
  echo "Applying $f"
  docker exec -i "$CH" clickhouse-client --multiquery < "$f"
done
docker exec "$CH" clickhouse-client --query "SHOW TABLES FROM gdelt"
