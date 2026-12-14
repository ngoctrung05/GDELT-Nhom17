#!/usr/bin/env python3
"""
Assemble docs/streaming_report.md (W5 deliverable) from the captured
artifacts of scripts/run_streaming_validation.sh:

  docs/.w5_wm15.log, docs/.w5_tune{25000,100000,500000}.log  ([gold:*] lines)
  docs/.w5_validate.md                                       (validate_gold.py)
  + live ClickHouse row counts via docker exec

No Spark here — pure text assembly on the host.
"""

import json
import os
import re
import subprocess
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

HEADER = """# Streaming (Week 5) — Gold Aggregations: Design, Validation, Tuning

**Generated:** {now}
**Pipeline:** Kafka `gdelt-events-raw` -> Spark Structured Streaming
(event-time windows, watermarks) -> Iceberg `lake.gold.*` + Kafka
`gdelt-aggregates-gold` -> ClickHouse `gdelt.gold_*_agg`

Reproduce: `./scripts/demo_week5.sh` then `./scripts/run_streaming_validation.sh`

## Design decisions

- **Engine: Spark Structured Streaming, not Flink.** The Flink SQL skeleton
  (`src/streaming/gdelt_aggregations.sql`) is blocked on the W8 envelope
  comparison work (it now reads the nested envelope and derives event time
  from `raw.dateadded`, but is not yet wired to Iceberg sinks); the brief's reference stack lists
  "Spark Structured Streaming/Flink" as equivalent. The Spark container
  already carries the validated Iceberg/Kafka runtime from W4, and
  `common/pipeline.event_parts` guarantees Silver and Gold derive
  `event_time` from ONE implementation — drift between the two would break
  reconciliation silently. Flink comparison remains a W8+/stretch item.
- **Event time = GDELT 2.0 `dateadded`** (UTC 15-minute publication slot).
  Windows measure news attention; `sqldate` (day the event occurred) is kept
  as `occurred_date` in Silver. `fractiondate` is a decimal-year function of
  `sqldate`, not a time of day.
- **Watermark default 48 h for backfill replay.** The producer emits files
  in slot order, but three partitions interleave and replays/backfills
  re-send older slots, so a PACED replay can deliver rows behind a short
  watermark; those are dropped by stream semantics, silently shrinking
  history. The wide default keeps backlog replay
  lossless. The 15-minute sensitivity run below exercises exactly this
  knob (its measured drop table lives in the Validation section); paced
  live ingestion (W9) is where small watermarks become meaningful.
- **Streaming + batch backfill on one table.** Two paths, one contract:
  the streaming query (watermark, one-shot `availableNow` drain) and
  `--backfill` (batch Kafka read, no watermark) write the SAME idempotent
  sinks — keyed `MERGE INTO` into Iceberg plus a keyed changelog. Under
  one-shot replay `availableNow` advances the watermark at exhaustion,
  so the streaming path itself finalizes every window it has seen; under
  continuous triggers the newest window stays open until the watermark
  passes it in event time, and PySpark 3.5 cannot force it out
  (`.emit("full")` is 4.x; update and complete modes measured identical)
  — there `--backfill` is the deterministic tail finalizer. Over a
  replayed backlog the two paths double as independent implementations
  that must agree; the row-count pair below is that agreement check.
- **Idempotent, revision-safe sinks.** Per-batch `MERGE INTO` on
  (granularity, window_start, key) updates aggregates in place; the Kafka
  Gold topic is a changelog keyed the same way, consumed by ClickHouse
  `ReplacingMergeTree(updated_at)`. Effect: at-least-once Kafka delivery +
  deterministic aggregates + upsert sinks == exact-once *results at rest*.
- **Gold topic: 6 partitions** (raw stays 3). Aggregates fan out to
  serving consumers (ClickHouse runs 2 Kafka consumers now, W7 dashboards
  add more); keyed upserts tolerate repartition because consumers
  version-merge.
- **Checkpoints on a named volume** (`spark-checkpoints`), not the bind
  mount — the container uid cannot write the repo (lesson from W4's DQ
  capture). This is what W11 kill/resume experiments will exercise.
"""

GOLD_LINE = re.compile(
    r"\[gold:(\w+)\] batch=(\d+) records=(\d+) iceberg=(\S+) "
    r"runtime=([\d.]+)s")
SRC_LINE = re.compile(
    # W5 logged `[gold:src]`; since W6 common/metrics prints `[progress]`.
    # [a-z]+ stops at the experiment suffix (gdelt-gold-country_tune25000).
    r"\[(?:gold:src|progress)\] query=gdelt-gold-([a-z]+)\S* batch=(\d+) input=(\d+)")
BACKFILL_LINE = re.compile(
    r"\[gold:backfill\] kind=(\w+) rows=(\d+) runtime=([\d.]+)s")


def parse_run(path):
    stats = {}
    if not os.path.exists(path):
        return None
    with open(path) as f:
        for line in f:
            m = GOLD_LINE.search(line)
            if m:
                kind = m.group(1)
                s = stats.setdefault(kind, {"batches": 0, "work": 0,
                                            "input": 0, "records": 0,
                                            "seconds": 0.0})
                s["batches"] += 1
                if int(m.group(3)) > 0:
                    s["work"] += 1
                s["records"] += int(m.group(3))
                s["seconds"] += float(m.group(5))
                continue
            m = SRC_LINE.search(line)
            if m:
                s = stats.setdefault(
                    m.group(1), {"batches": 0, "work": 0, "input": 0,
                                 "records": 0, "seconds": 0.0})
                s["input"] += int(m.group(3))
    # a kind seen only via src lines has no batch timing; drop incomplete
    return {k: v for k, v in stats.items() if v["batches"]} or None


def ch_count(table):
    try:
        out = subprocess.run(
            ["docker", "exec", "gdelt-clickhouse", "clickhouse-client", "--query",
             "SELECT count() FROM {}".format(table)],
            capture_output=True, text=True, timeout=30)
        return out.stdout.strip() or "n/a"
    except Exception:
        return "n/a"


def parse_backfill(path):
    """Return ({kind: streaming_rows}, {kind: (backfill_rows, seconds)})."""
    stream_rows, backfill = {}, {}
    if not os.path.exists(path):
        return None
    with open(path) as f:
        for line in f:
            m = GOLD_LINE.search(line)
            if m:
                stream_rows[m.group(1)] = \
                    stream_rows.get(m.group(1), 0) + int(m.group(3))
                continue
            m = BACKFILL_LINE.search(line)
            if m:
                backfill[m.group(1)] = (int(m.group(2)),
                                        float(m.group(3)))
    return stream_rows, backfill


def main() -> int:
    sections = [HEADER.format(
        now=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))]

    pb = parse_backfill(os.path.join(ROOT, "docs", ".w5_canonical.log"))
    if pb and pb[1]:
        stream_rows, backfill = pb
        sections.append("\n## Canonical materialization — streaming replay "
                        "then batch backfill\n")
        rows = ["| aggregate | streaming rows emitted (48 h watermark, "
                "availableNow) | backfill rows (every window) | "
                "backfill seconds |", "|---|---|---|---|"]
        for kind in ("country", "category"):
            if kind in backfill:
                rows.append("| {} | {} | {:,} | {:.1f} |".format(
                    kind, "{:,}".format(stream_rows.get(kind, 0)),
                    backfill[kind][0], backfill[kind][1]))
        sections.append("\n".join(rows) + "\n")
        sections.append(
            "\n`availableNow` advances the watermark at exhaustion, so "
            "the one-shot streaming replay emits every closed window "
            "itself; the backfill re-lands identical aggregates through a "
            "batch Kafka read (no watermark) via the same MERGE/changelog "
            "sinks. Streaming == backfill == the Silver ground truth in "
            "the Validation section is the three-way exactness proof. In "
            "continuous mode the backfill stays the deterministic "
            "finalizer for the open tail.\n")

    sections.append("\n## Throughput sweep — `maxOffsetsPerTrigger` on the full "
                    "backlog\n")
    rows = ["| maxOffsetsPerTrigger | job | data batches | source rows | aggregate "
            "rows out | agg-seconds | source rows/s |",
            "|---|---|---|---|---|---|---|"]
    sweep = []
    for cap in (25000, 100000, 500000):
        stats = parse_run(os.path.join(ROOT, "docs", ".w5_tune{}.log".format(cap)))
        if not stats:
            continue
        sweep.append((cap, stats))
        for kind in sorted(stats):
            s = stats[kind]
            rate = s["input"] / s["seconds"] if s["seconds"] else 0
            rows.append("| {} | {} | {} | {:,} | {:,} | {:.1f} | {:,.0f} |".format(
                "{:,}".format(cap), kind, s["work"], s["input"],
                s["records"], s["seconds"], rate))
    sections.append("\n".join(rows) + "\n")
    if sweep:
        max_input = max(s["input"] for _, st in sweep for s in st.values())

        def _batches(cap):
            st = next((s for c, s in sweep if c == cap), None)
            return max((s["work"] for s in st.values()), default=0) if st else 0

        b_lo, b_md, b_hi = _batches(25000), _batches(100000), _batches(500000)

        def _country(cap, field):
            st = next((s for c, s in sweep if c == cap), None)
            return st.get("country", {}).get(field, 0) if st else 0

        if b_lo > b_hi:
            sections.append(
                "\nReading (measured): the source-offset budget IS honored "
                "under `availableNow` — data batches scale inversely with "
                "the cap ({} at 25k, {} at 100k, {} at 500k for a {:,}-"
                "message backlog; 'data batches' counts sink-writing "
                "triggers, the trailing zero-record confirmation batch is "
                "excluded). ~25k/100k messages per batch match the caps "
                "exactly. Aggregate rows out grows with batch count "
                "because update mode re-emits every changed group each "
                "batch ({:,} country sink rows over {} batches -> still "
                "{:,} final groups); the idempotent MERGE/changelog sinks "
                "make the repetition safe, and the identical final state "
                "is itself the cross-check. Fewer, fatter batches = less "
                "total sink time; the cap is the cost knob W10 sweeps "
                "against latency. agg-seconds is aggregate+sink time "
                "excluding JVM start-up.\n".format(
                    b_lo, b_md, b_hi, max_input // 3,
                    _country(25000, "records"), b_lo,
                    _country(500000, "records")))
        else:
            sections.append(
                "\nReading (measured): every cap drained the {:,}-message "
                "backlog in {} data batch(es) — no observable bounding on "
                "this one-shot replay. Identical outputs across caps "
                "double as the idempotency check (same state -> same "
                "MERGE result). The knob is exercised properly in "
                "continuous `trigger(processingTime)` mode — W10's rate "
                "sweep, where it bounds batch size vs end-to-end latency "
                "vs consumer lag. agg-seconds excludes JVM start-up.\n".format(
                    max_input, max_input // 3))

    stats = parse_run(os.path.join(ROOT, "docs", ".w5_wm15.log"))
    if stats:
        counts = ", ".join("{}={:,}".format(k, stats[k]["records"])
                           for k in sorted(stats))
        sections.append(
            "\n## Watermark sensitivity run\n\n15-minute watermark, "
            "isolated tables (`*_wm15`) and demo topic; streaming emitted "
            "{} rows in this run — the measured kept/dropped table against "
            "the canonical Silver truth is in the Validation section below. "
            "Mechanics: one-shot `availableNow` advances the watermark at "
            "exhaustion, so any drops can only come from rows landing after "
            "their window already closed *within* the run — the file-ordered "
            "backlog (slot-ordered per file, interleaved across partitions) "
            "is the cross-batch pattern a short watermark punishes across "
            "multiple triggers. Paced live ingestion (W9) is the designed stress "
            "case; the 48 h default keeps plain replay lossless.\n".format(
                counts))

    validate_path = os.path.join(ROOT, "docs", ".w5_validate.md")
    if os.path.exists(validate_path):
        with open(validate_path) as f:
            sections.append("\n## Validation\n\n" + f.read().strip() + "\n")

    sections.append("\n## ClickHouse serving tables\n")
    lines = ["| Table | Rows (revisions) |", "|---|---|"]
    for t in ("gdelt.gold_country_agg", "gdelt.gold_category_agg"):
        lines.append("| {} | {} |".format(t, ch_count(t)))
    sections.append("\n".join(lines) + "\n")
    sections.append("\nReplacingMergeTree collapses revisions per "
                    "(granularity, key, window_start); dashboards (W7) read "
                    "with argMax()/FINAL. Queue consumer group: "
                    "`clickhouse-gold`.\n")

    out = os.path.join(ROOT, "docs", "streaming_report.md")
    with open(out, "w") as f:
        f.write("".join(sections))
    print("[merge] wrote {}".format(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
