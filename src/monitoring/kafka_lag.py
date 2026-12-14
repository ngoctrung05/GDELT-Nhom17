#!/usr/bin/env python3
"""
Kafka offset / consumer-lag monitor -> ClickHouse gdelt.kafka_offsets.

Every --interval seconds, for every topic in --topics:
  * one row with consumer_group = '' and the topic's end offset (sum over
    partitions) — its derivative is the ingest rate (records/s) on the
    dashboard;
  * one row per consumer group that has committed offsets on the topic:
    committed offset and lag = end - committed.

Spark Structured Streaming keeps its Kafka offsets in the checkpoint, not in
a consumer group, so Spark lag is NOT visible here — it is recorded per
micro-batch by the progress listener (gdelt.stream_progress.kafka_lag).
This monitor covers the producer side and the ClickHouse Kafka-engine
consumers (clickhouse-gold, clickhouse-bursts).

Host:  .venv/bin/python src/monitoring/kafka_lag.py            (Ctrl-C to stop)
       CLICKHOUSE_URL defaults to http://localhost:8123 on the host.
"""

import argparse
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("CLICKHOUSE_URL", "http://localhost:8123")
from common.metrics import insert_rows, now_str  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logging.getLogger("kafka").setLevel(logging.WARNING)
log = logging.getLogger("kafka-lag")

DEFAULT_TOPICS = "gdelt-events-raw,gdelt-gkg-raw,gdelt-aggregates-gold,gdelt-bursts"


def list_group_ids(admin):
    """kafka-python 3.x: list_groups() -> [{'group_id': ...}];
    2.x: list_consumer_groups() -> [(group_id, protocol_type)]."""
    if hasattr(admin, "list_groups"):
        return [g["group_id"] for g in admin.list_groups()]
    return [g[0] for g in admin.list_consumer_groups()]


def group_offsets(admin, gid):
    """{TopicPartition: OffsetAndMetadata} for one group (3.x nests by group)."""
    if hasattr(admin, "list_group_offsets"):
        return admin.list_group_offsets(gid).get(gid, {})
    return admin.list_consumer_group_offsets(gid)


def snapshot(admin, consumer, topics):
    from kafka import TopicPartition

    rows, ts = [], now_str()
    parts = {t: [TopicPartition(t, p) for p in (consumer.partitions_for_topic(t) or [])]
             for t in topics}
    ends = consumer.end_offsets([tp for tps in parts.values() for tp in tps])
    end_by_topic = {t: sum(ends.get(tp, 0) for tp in tps) for t, tps in parts.items()}
    for t, end in end_by_topic.items():
        rows.append({"ts": ts, "topic": t, "consumer_group": "", "end_offset": end,
                     "committed_offset": end, "lag": 0})
    for gid in list_group_ids(admin):
        try:
            offsets = group_offsets(admin, gid)
        except Exception as e:  # noqa: BLE001
            log.debug("group %s: %s", gid, e)
            continue
        by_topic = {}
        for tp, meta in offsets.items():
            if tp.topic in end_by_topic and meta.offset >= 0:
                c, e = by_topic.get(tp.topic, (0, 0))
                by_topic[tp.topic] = (c + meta.offset, e + ends.get(tp, 0))
        for t, (committed, end) in by_topic.items():
            rows.append({"ts": ts, "topic": t, "consumer_group": gid, "end_offset": end,
                         "committed_offset": committed, "lag": end - committed})
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description="Kafka offsets/lag -> ClickHouse")
    ap.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topics", default=os.getenv("LAG_TOPICS", DEFAULT_TOPICS))
    ap.add_argument("--interval", type=float, default=10.0)
    ap.add_argument("--once", action="store_true", help="one snapshot, print, exit")
    args = ap.parse_args()

    from kafka import KafkaAdminClient, KafkaConsumer

    topics = [t for t in args.topics.split(",") if t]

    def connect():
        """(admin, consumer), retrying until Kafka answers — on Kubernetes this
        pod usually starts before the brokers, and a broker may be killed on
        purpose during the fault-injection experiment."""
        delay = 5
        while True:
            try:
                return (KafkaAdminClient(bootstrap_servers=args.bootstrap_servers),
                        KafkaConsumer(bootstrap_servers=args.bootstrap_servers))
            except Exception as e:  # noqa: BLE001 — kafka-python raises several types
                if args.once:
                    raise
                log.warning("Kafka not reachable at %s (%s) — retry in %ds",
                            args.bootstrap_servers, e, delay)
                time.sleep(delay)
                delay = min(delay * 2, 60)

    admin, consumer = connect()
    try:
        while True:
            try:
                rows = snapshot(admin, consumer, topics)
            except Exception as e:  # noqa: BLE001 — reconnect instead of crashing
                if args.once:
                    raise
                log.warning("snapshot failed (%s) — reconnecting", e)
                for c in (consumer, admin):
                    try:
                        c.close()
                    except Exception:  # noqa: BLE001
                        pass
                time.sleep(args.interval)
                admin, consumer = connect()
                continue
            ok = insert_rows("gdelt.kafka_offsets", rows)
            if args.once:
                for r in rows:
                    print("{topic:<24} {consumer_group:<20} end={end_offset:<10} "
                          "lag={lag}".format(**r))
                return 0 if ok else 1
            log.info("%d offset rows -> ClickHouse (%s)", len(rows), "ok" if ok else "FAILED")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0
    finally:
        consumer.close()
        admin.close()

if __name__ == "__main__":
    sys.exit(main())
