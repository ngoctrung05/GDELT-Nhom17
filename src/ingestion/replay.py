#!/usr/bin/env python3
"""
Paced replay of archived GDELT slots: raw zone (S3) -> Kafka.

Simulates live GDELT updates from history (the brief's "historical data and
simulated live updates"). Slots are read from the immutable raw zone — the
SAME bytes the original ingestion archived — and published through the
producer's own publish path (identical envelopes), one 15-minute slot at a
time:

  --slot-seconds S   wall-clock seconds per 15-min slot (900 = real time,
                     60 = 15x speed-up, 0 = as fast as possible)
  --max-rate N       cap at N records/s (throughput experiments: step the
                     input rate and watch processing rate / Kafka lag)

Every replayed record gets a fresh Kafka timestamp (CreateTime = publish
time), which the Gold layer carries as `max_ingest_ts` — so end-to-end
latency is measured from replay publish to ClickHouse visibility. Event
time stays GDELT's `dateadded`, so windows and bursts reproduce the
historical timeline exactly; downstream sinks are idempotent, so replaying a
range that was already ingested revises nothing (counts dedup on the record
ids).

Run on the host with the ingestion venv:
  .venv/bin/python src/ingestion/replay.py --start 2024-01-02T00:00 \
      --end 2024-01-02T23:45 --slot-seconds 20
"""

import argparse
import logging
import os
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingestion.gdelt_producer import (  # noqa: E402
    DEFAULT_FEEDS, PRODUCERS, Throttle, Totals, make_producer, parse_feeds,
    slot_range,
)
from storage import raw_archive  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("replay")


def parse_ts(value: str) -> datetime:
    for fmt in ("%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            pass
    raise argparse.ArgumentTypeError("expected YYYY-MM-DD[THH:MM]: " + value)


def main() -> int:
    ap = argparse.ArgumentParser(description="Paced raw-zone -> Kafka replay")
    ap.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "gdelt-events-raw"))
    ap.add_argument("--gkg-topic", default=os.getenv("KAFKA_GKG_TOPIC", "gdelt-gkg-raw"))
    ap.add_argument("--feeds", type=parse_feeds,
                    default=parse_feeds(os.getenv("GDELT_FEEDS", DEFAULT_FEEDS)))
    ap.add_argument("--start", type=parse_ts, required=True,
                    help="first slot (UTC), e.g. 2024-01-02T00:00")
    ap.add_argument("--end", type=parse_ts,
                    help="last slot (UTC, inclusive); default: end of the start day")
    ap.add_argument("--slot-seconds", type=float, default=60,
                    help="wall seconds per 15-min slot (900 = real time, 0 = max speed)")
    ap.add_argument("--max-rate", type=float, default=0, help="records/s cap (0 = none)")
    args = ap.parse_args()

    start = args.start.replace(minute=args.start.minute // 15 * 15, second=0)
    end = args.end or start.replace(hour=23, minute=45)
    if end < start:
        ap.error("--end before --start")

    s3 = raw_archive.make_client()
    raw_archive.require_ready(s3, raw_archive.bucket_from_env())
    producer = make_producer(args.bootstrap_servers)
    topics = {"events": args.topic, "gkg": args.gkg_topic}
    throttle = Throttle(args.max_rate)
    totals = Totals(args.feeds)
    t_start = time.monotonic()
    try:
        for i, file_ts in enumerate(slot_range(start, end)):
            t_slot = time.monotonic()
            counts = {}
            for feed in args.feeds:
                data = raw_archive.read_zip(s3, file_ts, feed)
                if data is None:
                    logger.warning("%s %s not in raw zone — skipped", feed, file_ts)
                    counts[feed] = 0
                    continue
                counts[feed] = PRODUCERS[feed](producer, topics[feed], data,
                                               file_ts, throttle)
            totals.add(counts)
            elapsed = time.monotonic() - t_start
            logger.info("replay %s: %s (wall %.0fs)", file_ts,
                        " ".join("{}={}".format(f, n) for f, n in counts.items()),
                        elapsed)
            # Pace on the schedule (start + i*S), not per-slot sleeps, so
            # slow slots do not accumulate drift.
            if args.slot_seconds:
                wait = t_start + (i + 1) * args.slot_seconds - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
                elif time.monotonic() - t_slot > args.slot_seconds:
                    logger.warning("slot %s took longer than --slot-seconds (%.1fs) — "
                                   "replay is input-bound", file_ts, time.monotonic() - t_slot)
    except KeyboardInterrupt:
        logger.info("interrupted")
    finally:
        producer.close()
    logger.info("Replay total: %s in %.0fs", totals, time.monotonic() - t_start)
    return 0


if __name__ == "__main__":
    sys.exit(main())
