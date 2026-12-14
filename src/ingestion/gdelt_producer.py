#!/usr/bin/env python3
"""
GDELT 2.0 ingestion producer (Events + Global Knowledge Graph).

GDELT 2.0 publishes, every 15 minutes, one Events export
(gdeltv2/YYYYMMDDHHMMSS.export.CSV.zip, 61 columns, one row per event) and one
GKG file (gdeltv2/YYYYMMDDHHMMSS.gkg.csv.zip, 27 columns, one row per news
article with its themes/persons/organizations/locations/tone). For each slot
and each selected feed this producer:

  1. downloads the zip (md5-checked when the slot comes from lastupdate.txt),
  2. archives the bytes verbatim in the S3 raw zone (write-once, sha256
     metadata) — a record must exist in the immutable raw zone before it can
     appear downstream (pass --no-archive for Kafka-only experiments),
  3. publishes every row to Kafka as a JSON envelope:
       events -> gdelt-events-raw, keyed by globaleventid, all 61 fields
       gkg    -> gdelt-gkg-raw,    keyed by gkgrecordid, slim projection
                 (GKG_KAFKA_FIELDS; the 8.8 KB/row GCAM block stays in raw)

Slots are processed in order, so each topic's backlog is ordered by
publication time — the event-time column downstream windows use.

Modes:
  --start-date D [--end-date D2]   every 15-min slot of those UTC days (backfill)
  --latest                         the newest slot listed in lastupdate.txt
  --follow [--start-date D]        live tail: poll lastupdate.txt forever and
                                   ingest every new slot (gaps are filled; with
                                   --start-date it first catches up from D)

`--max-rate N` throttles publishing to N records/s per process (throughput
experiments); the replay tool (replay.py) reuses the same publish path.
"""

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import sys
import time
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Tuple
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# Shared column lists live in src/common — one source of truth per feed.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.gdelt_columns import (  # noqa: E402
    ENVELOPE_VERSION, FEEDS, GDELT_EVENT_COLS, GDELT_V2_BASE_URL,
    GKG_COLS, GKG_ENVELOPE_VERSION, GKG_KAFKA_FIELDS, feed_url,
)
from storage import raw_archive  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)
# kafka-python logs every connection open/close at INFO.
logging.getLogger("kafka").setLevel(logging.WARNING)

SLOT = timedelta(minutes=15)
LASTUPDATE_URL = GDELT_V2_BASE_URL + "/lastupdate.txt"
USER_AGENT = "gdelt-ingest/2.0"
DEFAULT_FEEDS = "events,gkg"

# GKG rows carry multi-KB fields (GCAM, extras); never let one odd row abort
# a whole file.
csv.field_size_limit(64 * 1024 * 1024)


def http_get(url: str, timeout: int = 120) -> bytes:
    logger.debug("GET %s", url)
    req = Request(url, headers={"User-Agent": USER_AGENT})
    with urlopen(req, timeout=timeout) as response:
        return response.read()


def parse_slot(file_ts: str) -> datetime:
    return datetime.strptime(file_ts, "%Y%m%d%H%M%S")


def slot_range(first: datetime, last: datetime) -> Iterator[str]:
    """YYYYMMDDHHMMSS for every 15-min slot in [first, last] (inclusive)."""
    t = first
    while t <= last:
        yield t.strftime("%Y%m%d%H%M%S")
        t += SLOT


def day_slots(start: datetime, end: datetime) -> Iterator[str]:
    """Every 15-min slot from start 00:00 to end 23:45 UTC."""
    first = start.replace(hour=0, minute=0, second=0, microsecond=0)
    last = end.replace(hour=23, minute=45, second=0, microsecond=0)
    return slot_range(first, last)


def latest_slot() -> Tuple[str, Dict[str, Tuple[str, str]]]:
    """(file_ts, {feed: (url, md5)}) of the newest slot in lastupdate.txt.

    lastupdate.txt lists three lines (export, mentions, gkg) for ONE slot:
    `<size> <md5> <url>`.
    """
    text = http_get(LASTUPDATE_URL, timeout=30).decode("utf-8")
    found: Dict[str, Tuple[str, str]] = {}
    file_ts = None
    for line in text.splitlines():
        parts = line.split()
        if len(parts) != 3:
            continue
        _size, md5, url = parts
        # lastupdate.txt still lists http:// URLs, which 301 to https.
        url = url.replace("http://", "https://", 1)
        for feed, spec in FEEDS.items():
            if url.endswith(spec["suffix"]):
                file_ts = url.rsplit("/", 1)[1].split(".", 1)[0]
                found[feed] = (url, md5)
    if not file_ts:
        raise RuntimeError("no known feed in {}".format(LASTUPDATE_URL))
    return file_ts, found


def iter_rows(zip_bytes: bytes, cols: List[str]) -> Iterator[dict]:
    """Yield parsed rows of a GDELT 2.0 zip with exactly len(cols) fields.

    Rows with another field count are skipped with a warning: a short row
    would otherwise be silently mis-aligned onto the wrong column names (the
    exact failure mode of reading a 1.0 file with a 2.0 schema or vice versa).
    """
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        name = zf.namelist()[0]
        with zf.open(name) as f:
            reader = csv.reader(
                # GKG occasionally carries non-UTF-8 bytes in names/quotes.
                io.TextIOWrapper(f, encoding="utf-8", errors="replace", newline=""),
                delimiter="\t",
                quoting=csv.QUOTE_NONE,
            )
            bad = 0
            for fields in reader:
                if len(fields) != len(cols):
                    bad += 1
                    continue
                yield dict(zip(cols, fields))
            if bad:
                logger.warning("%s: skipped %d row(s) with != %d fields",
                               name, bad, len(cols))


def iter_event_rows(zip_bytes: bytes) -> Iterator[dict]:
    return iter_rows(zip_bytes, GDELT_EVENT_COLS)


def normalize_row(row: dict, keep: Optional[List[str]] = None) -> dict:
    """Empty strings -> None (optionally projecting to `keep`)."""
    keys = keep or list(row.keys())
    return {k: (row[k] if row[k] != "" else None) for k in keys}


class Throttle:
    """Token bucket: at most `rate` records/s (0 = unlimited)."""

    def __init__(self, rate: float = 0):
        self.rate = float(rate or 0)
        self.t0 = time.monotonic()
        self.sent = 0

    def __call__(self) -> None:
        if not self.rate:
            return
        self.sent += 1
        ahead = self.sent / self.rate - (time.monotonic() - self.t0)
        if ahead > 0.01:
            time.sleep(ahead)


def _send(producer, topic, key, message, throttle):
    if throttle:
        throttle()
    producer.send(
        topic,
        key=key.encode("utf-8") if key else None,
        value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
    )


def produce_events(producer, topic: str, zip_bytes: bytes, file_ts: str,
                   throttle: Optional[Throttle] = None) -> int:
    """Publish one Events export's rows as envelope v2; return count."""
    ingest_date = "{}-{}-{}".format(file_ts[:4], file_ts[4:6], file_ts[6:8])
    count = 0
    for row in iter_event_rows(zip_bytes):
        normalized = normalize_row(row)
        message = {
            "envelope_version": ENVELOPE_VERSION,
            "ingest_date": ingest_date,
            "source_file": file_ts,
            "raw": normalized,
        }
        _send(producer, topic, normalized.get("globaleventid"), message, throttle)
        count += 1
    producer.flush()
    return count


# Backwards-compatible name used by earlier scripts/tests.
produce_file = produce_events


def produce_gkg(producer, topic: str, zip_bytes: bytes, file_ts: str,
                throttle: Optional[Throttle] = None) -> int:
    """Publish one GKG file's articles (slim projection); return count."""
    ingest_date = "{}-{}-{}".format(file_ts[:4], file_ts[4:6], file_ts[6:8])
    count = 0
    for row in iter_rows(zip_bytes, GKG_COLS):
        slim = normalize_row(row, GKG_KAFKA_FIELDS)
        message = {
            "envelope_version": GKG_ENVELOPE_VERSION,
            "feed": "gkg",
            "ingest_date": ingest_date,
            "source_file": file_ts,
            "raw": slim,
        }
        _send(producer, topic, slim.get("gkgrecordid"), message, throttle)
        count += 1
    producer.flush()
    return count


PRODUCERS = {"events": produce_events, "gkg": produce_gkg}


def ingest_slot(producer, topics: Dict[str, str], file_ts: str,
                feeds: List[str], sources: Optional[Dict[str, Tuple[str, str]]] = None,
                s3_client=None, throttle: Optional[Throttle] = None,
                missing: Optional[List[Tuple[str, str]]] = None,
                skip_existing: bool = False) -> Dict[str, int]:
    """Raw-archive then produce one 15-min slot for each feed.

    Returns {feed: records}; a feed GDELT did not publish (404) maps to 0 and
    is appended to ``missing`` as (file_ts, feed) when a list is passed.
    (Observed live: lastupdate.txt can list an export minutes before the
    file itself is downloadable, while the same slot's GKG already is.)
    """
    sources = sources or {}
    out = {}
    for feed in feeds:
        if skip_existing and s3_client is not None and raw_archive.head_key(
                s3_client, raw_archive.bucket_from_env(),
                raw_archive.raw_s3_key(file_ts, feed)):
            # Already archived => already published by an earlier run (the
            # archive step precedes publishing). Resume without duplicating.
            out[feed] = 0
            continue
        url, md5 = sources.get(feed, (feed_url(file_ts, feed), None))
        try:
            zip_bytes = http_get(url)
        except HTTPError as e:
            if e.code == 404:
                # GDELT occasionally skips a slot; not an ingestion error.
                logger.warning("%s %s not published (404) — skipped", feed, file_ts)
                out[feed] = 0
                if missing is not None:
                    missing.append((file_ts, feed))
                continue
            raise
        if md5 and hashlib.md5(zip_bytes).hexdigest() != md5:
            raise RuntimeError("md5 mismatch for {} (truncated download?)".format(url))
        if s3_client is not None:
            raw_archive.archive_zip(s3_client, file_ts, zip_bytes, url, feed=feed)
        out[feed] = PRODUCERS[feed](producer, topics[feed], zip_bytes, file_ts, throttle)
    logger.info("%s: %s", file_ts,
                " ".join("{}={}".format(f, n) for f, n in out.items()))
    return out


# Backwards-compatible single-feed entry point (Events only).
def ingest_file(producer, topic: str, file_ts: str, url: Optional[str] = None,
                md5: Optional[str] = None, s3_client=None) -> int:
    sources = {"events": (url, md5)} if url else None
    return ingest_slot(producer, {"events": topic}, file_ts, ["events"],
                       sources, s3_client)["events"]


def make_producer(bootstrap_servers: str):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        linger_ms=50,
        batch_size=256 * 1024,
        retries=5,
        # GKG envelopes are ~1 KB but a few articles list hundreds of names.
        max_request_size=8 * 1024 * 1024,
    )


def parse_feeds(value: str) -> List[str]:
    feeds = [f.strip() for f in value.split(",") if f.strip()]
    unknown = set(feeds) - set(FEEDS)
    if unknown or not feeds:
        raise argparse.ArgumentTypeError(
            "feeds must be a comma list of {}".format(sorted(FEEDS)))
    return feeds


class Totals:
    def __init__(self, feeds):
        self.records = {f: 0 for f in feeds}
        self.files = {f: 0 for f in feeds}

    def add(self, counts: Dict[str, int]) -> None:
        for f, n in counts.items():
            self.records[f] += n
            self.files[f] += n > 0

    def __str__(self):
        return ", ".join("{}: {} records from {} file(s)".format(
            f, self.records[f], self.files[f]) for f in self.records)


def run_slots(producer, topics, slots, feeds, s3_client, throttle, totals,
              missing=None, skip_existing=False, slot_seconds: float = 0) -> None:
    t0 = time.monotonic()
    for i, (file_ts, sources) in enumerate(slots):
        if slot_seconds and i:
            # Paced backfill: publish slot i at t0 + i*S (schedule-based, so a
            # slow download does not accumulate drift) — simulated live feed
            # straight from GDELT for data not yet in the pipeline.
            wait = t0 + i * slot_seconds - time.monotonic()
            if wait > 0:
                time.sleep(wait)
        try:
            totals.add(ingest_slot(producer, topics, file_ts, feeds, sources,
                                   s3_client, throttle, missing, skip_existing))
        except (URLError, OSError) as e:
            # Transient network trouble on one slot must not lose the rest
            # of a multi-day backfill; the slot can be re-run (raw archive
            # is write-once, Silver/Gold sinks are idempotent).
            logger.error("slot %s failed: %s — re-run this slot later", file_ts, e)


RETRY_POLLS = 10


def follow(producer, topics, feeds, s3_client, throttle, totals,
           start: Optional[datetime], poll_seconds: int) -> None:
    """Live tail of lastupdate.txt; fills gaps between polls.

    Files that 404 are retried on the next RETRY_POLLS polls before being
    given up (logged), so a late-uploaded export is not lost.
    """
    last_done: Optional[datetime] = start - SLOT if start else None
    pending: Dict[Tuple[str, str], int] = {}
    while True:
        for (ts, feed), tries in list(pending.items()):
            again: List[Tuple[str, str]] = []
            try:
                totals.add(ingest_slot(producer, topics, ts, [feed], None,
                                       s3_client, throttle, again))
            except (URLError, OSError) as e:
                logger.error("retry %s %s failed: %s", feed, ts, e)
                again.append((ts, feed))
            if again and tries + 1 < RETRY_POLLS:
                pending[(ts, feed)] = tries + 1
            else:
                pending.pop((ts, feed))
                if again:
                    logger.error("%s %s still missing after %d polls — giving up",
                                 feed, ts, RETRY_POLLS)
        try:
            newest_ts, sources = latest_slot()
        except (URLError, OSError, RuntimeError) as e:
            logger.error("lastupdate.txt unavailable: %s — retrying", e)
            time.sleep(poll_seconds)
            continue
        newest = parse_slot(newest_ts)
        if last_done is None:
            last_done = newest - SLOT
        if newest > last_done:
            slots = [(ts, sources if ts == newest_ts else None)
                     for ts in slot_range(last_done + SLOT, newest)]
            missing: List[Tuple[str, str]] = []
            run_slots(producer, topics, slots, feeds, s3_client, throttle, totals,
                      missing)
            for key in missing:
                pending.setdefault(key, 0)
            last_done = newest
            logger.info("follow: caught up to %s (%s)", newest_ts, totals)
        time.sleep(poll_seconds)


def main() -> int:
    parser = argparse.ArgumentParser(description="GDELT 2.0 Events + GKG Kafka producer")
    parser.add_argument("--bootstrap-servers",
                        default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "gdelt-events-raw"),
                        help="Events topic")
    parser.add_argument("--gkg-topic", default=os.getenv("KAFKA_GKG_TOPIC", "gdelt-gkg-raw"))
    parser.add_argument("--feeds", type=parse_feeds,
                        default=parse_feeds(os.getenv("GDELT_FEEDS", DEFAULT_FEEDS)),
                        help="comma list of feeds to ingest (default events,gkg)")
    parser.add_argument("--start-date", help="first UTC day YYYY-MM-DD (all 96 slots)")
    parser.add_argument("--latest", action="store_true",
                        help="ingest the newest slot listed in lastupdate.txt")
    parser.add_argument("--follow", action="store_true",
                        help="live tail: poll lastupdate.txt and ingest new slots forever")
    parser.add_argument("--poll-seconds", type=int, default=60)
    parser.add_argument("--end-date", help="last UTC day YYYY-MM-DD (default: start-date)")
    parser.add_argument("--max-files", type=int, default=0,
                        help="stop after N slots (quick samples); 0 = no limit")
    parser.add_argument("--max-rate", type=float, default=0,
                        help="throttle to N records/s (0 = unlimited)")
    parser.add_argument("--slot-seconds", type=float, default=0,
                        help="pace a backfill: wall seconds per 15-min slot "
                             "(900 = real time, 30 = 30x); 0 = as fast as possible")
    parser.add_argument("--no-archive", action="store_true",
                        help="skip the S3 raw-zone archive step (Kafka-only ingestion)")
    parser.add_argument("--skip-existing", action="store_true",
                        help="resume a backfill: skip slots/feeds already in the raw "
                             "zone (they were published when archived)")
    args = parser.parse_args()
    if args.skip_existing and args.no_archive:
        parser.error("--skip-existing needs the raw zone (drop --no-archive)")

    modes = sum([bool(args.start_date) and not args.follow, args.latest, args.follow])
    if modes != 1:
        parser.error("choose exactly one of --start-date, --latest, --follow "
                     "(--follow may be combined with --start-date)")

    s3_client = None
    if not args.no_archive:
        s3_client = raw_archive.make_client()
        raw_archive.require_ready(s3_client, raw_archive.bucket_from_env())
        logger.info("raw-zone archiving to %s://%s at %s", raw_archive.uri_scheme(),
                    raw_archive.bucket_from_env(), raw_archive.endpoint_from_env())

    topics = {"events": args.topic, "gkg": args.gkg_topic}
    throttle = Throttle(args.max_rate)
    totals = Totals(args.feeds)
    producer = make_producer(args.bootstrap_servers)
    try:
        if args.follow:
            start = datetime.strptime(args.start_date, "%Y-%m-%d") if args.start_date else None
            follow(producer, topics, args.feeds, s3_client, throttle, totals,
                   start, args.poll_seconds)
        else:
            if args.latest:
                ts, sources = latest_slot()
                slots = [(ts, sources)]
            else:
                start = datetime.strptime(args.start_date, "%Y-%m-%d")
                end = datetime.strptime(args.end_date, "%Y-%m-%d") if args.end_date else start
                if end < start:
                    parser.error("--end-date is before --start-date")
                slots = [(ts, None) for ts in day_slots(start, end)]
            if args.max_files:
                slots = slots[: args.max_files]
            run_slots(producer, topics, slots, args.feeds, s3_client, throttle, totals,
                      skip_existing=args.skip_existing, slot_seconds=args.slot_seconds)
    except KeyboardInterrupt:
        logger.info("interrupted")
    finally:
        producer.close()

    logger.info("Total: %s", totals)
    return 0


if __name__ == "__main__":
    sys.exit(main())
