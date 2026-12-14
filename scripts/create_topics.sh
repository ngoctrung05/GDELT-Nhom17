#!/usr/bin/env bash
set -euo pipefail

# Create Kafka topics for the GDELT pipeline.
# Uses the existing Kafka broker at localhost:9092.

BROKER=${KAFKA_BOOTSTRAP:-localhost:9092}
CONTAINER=${KAFKA_CONTAINER:-gdelt-kafka}
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

create_topic() {
  local topic=$1
  local partitions=${2:-3}
  local replication=${3:-1}

  echo "Creating topic: $topic (partitions=$partitions, replication=$replication)"

  docker exec "$CONTAINER" "$KAFKA_TOPICS" \
    --bootstrap-server "$BROKER" \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor "$replication" \
    --config retention.ms=604800000 \
    --config cleanup.policy=delete
}

create_topic "gdelt-events-raw" 3 1
# GKG articles (slim projection, ~1 KB each, ~100-200k/day). 6 partitions so
# the W10 scale-out runs (1 -> 2 -> 4 executors) are not capped by source
# parallelism.
create_topic "gdelt-gkg-raw" 6 1
create_topic "gdelt-events-silver" 3 1
# Gold: 6 partitions — aggregates fan out to serving consumers (ClickHouse
# uses kafka_num_consumers=2; W7 dashboards and any Flink sink can add
# parallelism without repartitioning). W5 tuning note: docs/streaming_report.md.
create_topic "gdelt-aggregates-gold" 6 1
# Burst scores (keyed upserts, analytics/burst_detection.py -> ClickHouse).
create_topic "gdelt-bursts" 3 1
# Scratch topic for validation/tuning runs so experiments never churn the
# canonical Gold changelog consumed by ClickHouse.
create_topic "gdelt-aggregates-demo" 3 1

# Existing clusters created before the Gold repartition: raise partitions
# in place (append-only; safe for keyed upsert topics — consumers
# ReplacingMerge by key, order across repartitions is not relied upon).
docker exec "$CONTAINER" "$KAFKA_TOPICS" \
  --bootstrap-server "$BROKER" \
  --alter --topic gdelt-aggregates-gold --partitions 6 2>/dev/null \
  || echo "(gold already at 6 partitions — alter skipped)"

echo "Topics created. Listing:"
docker exec "$CONTAINER" "$KAFKA_TOPICS" --bootstrap-server "$BROKER" --list
