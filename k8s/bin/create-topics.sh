#!/usr/bin/env bash
# Create the pipeline topics (auto-create is disabled on the brokers).
# Replication: 1 on k3d, 3 (min ISR 2) on GKE; retention 7 d / 14 d.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
if [[ "$TARGET" == "gke" ]]; then RF=3; ISR=2; RET=$((14*24*3600*1000)); else RF=1; ISR=1; RET=$((7*24*3600*1000)); fi
topics=("gdelt-events-raw:3" "gdelt-gkg-raw:6" "gdelt-events-silver:3"
        "gdelt-aggregates-gold:6" "gdelt-bursts:3" "gdelt-aggregates-demo:3")
for tp in "${topics[@]}"; do
  t=${tp%%:*}; p=${tp##*:}
  kc exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions "$p" --replication-factor "$RF" \
    --config retention.ms="$RET" --config min.insync.replicas="$ISR" \
    --config cleanup.policy=delete >/dev/null
  echo "topic $t: partitions=$p rf=$RF min.isr=$ISR"
done
