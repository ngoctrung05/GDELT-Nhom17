#!/usr/bin/env python3
"""
Assemble docs/analytics_report.md — W6/W7 evidence:
  * design notes (aggregates, burst score, required function, dashboard)
  * Spark validation section (docs/.w6_validate.md from validate_w6.py)
  * serving checks straight from ClickHouse (HTTP, user `gdelt`)
  * end-to-end latency + streaming throughput from live runs
    (gdelt.pipeline_latency / gdelt.stream_progress, if any were recorded)

Host-side, stdlib only:  .venv/bin/python src/analytics/report_w6.py
"""

import base64
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
CH = os.getenv("CLICKHOUSE_URL", "http://localhost:8123")
AUTH = base64.b64encode("{}:{}".format(
    os.getenv("CLICKHOUSE_USER", "gdelt"), os.getenv("CLICKHOUSE_PASSWORD", "gdelt")
).encode()).decode()

DESIGN = """
## Design

**New Gold aggregates** (`src/streaming/window_aggregations.py`, same
15m/1h/24h tumbling event-time windows, same idempotent MERGE + keyed
changelog contract as W5):

| Aggregate | Source | Key | Serving table |
|---|---|---|---|
| `geo` | Events | 1°×1° action-location cell | `gdelt.gold_geo_agg` |
| `topic` | GKG articles | theme / person / organization (+ `total`) | `gdelt.gold_topic_agg` |

GKG articles are de-duplicated on `gkgrecordid` before the explode
(`dropDuplicatesWithinWatermark`), so a replayed slot cannot inflate topic
counts — inflated counts would fabricate bursts. The topic query keeps ~10⁶
open (window, topic) groups under the 48 h watermark, so streaming state moved
to **RocksDB** (changelog checkpointing).

**Burst score** (`src/analytics/burst_detection.py`) for subject *s* in window
*w* of granularity *g*:

* share `p = observed / window_total` — volume-normalized, so the daily news
  cycle and feed growth do not read as bursts;
* baseline `μ, σ` = mean/std of `p` over the previous *B* windows (24 h of 15-min,
  7 d of hourly, 28 d of daily windows), missing windows = 0, but only windows
  where the source had data count (`base_windows`);
* noise floor `sqrt(max(μ, 1/N)(1−μ)/N)` (binomial error of a share at volume N);
* `z = (p − μ) / max(σ, floor)`, `expected = μN`, `lift = (obs+1)/(expected+1)`;
* **burst** ⇔ observed ≥ 5/10/30 (15m/1h/24h) ∧ base_windows ≥ 16/12/3 ∧ z ≥ 3 ∧ lift ≥ 3.

Implemented with RANGE window frames over the window index (no zero-filling
join). `--follow` consumes the Gold changelog and re-scores exactly the windows
each micro-batch touched, so a burst is visible one trigger after its aggregate
lands.

**Required function** — *which topics increased most strongly in the latest
window relative to historical behavior?*

```sql
SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20)   -- ClickHouse
```
```bash
./scripts/run_bursts.sh --latest --top 20                        # Iceberg lake
```

**Geographical concentration**: `gdelt.geo_concentration` — Herfindahl index
over countries' share of located events per window, its inverse (effective
number of countries) and the top country's share; the map panel reads
`gold_geo_agg`.

**Latency instrumentation**: every Gold/burst row carries `max_ingest_ts`
(newest Kafka CreateTime among its inputs) and `updated_at` (Spark batch
commit); ClickHouse logs each revision's arrival (`gold_latency_log`), so
`gdelt.pipeline_latency` splits end-to-end latency into ingest→Spark and
Spark→serving without extra probes. Spark progress events (rows/s, Kafka lag,
state size) land in `gdelt.stream_progress`; producer/ClickHouse-consumer
offsets in `gdelt.kafka_offsets` (`src/monitoring/kafka_lag.py`).

**Dashboard**: Grafana at http://localhost:3000 (provisioned from
`docker/grafana/`, generator `build_dashboard.py`): headline stats, country
time series, CAMEO mix, rising-topics table, event map, theme attention, bursts
per window, concentration, and wall-clock pipeline panels (latency, processing
rate, ingest rate, lag).
"""


def ch(sql):
    req = Request("{}/?query={}".format(CH, quote(sql)), headers={"Authorization": "Basic " + AUTH})
    with urlopen(req, timeout=60) as r:
        text = r.read().decode("utf-8")
    return [line.split("\t") for line in text.splitlines() if line]


def md_table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def serving_section():
    parts = ["## Serving layer (ClickHouse)", ""]
    rows = []
    for table, key in (("gold_country_agg", "country"), ("gold_category_agg", "eventrootcode"),
                       ("gold_geo_agg", "cell"), ("gold_topic_agg", "topic"),
                       ("burst_scores", "subject")):
        for g, windows, n in ch("SELECT granularity, countDistinct(window_start), count() "
                                "FROM gdelt.{} FINAL GROUP BY 1 ORDER BY 1".format(table)):
            rows.append(("`{}`".format(table), g, "{:,}".format(int(windows)), "{:,}".format(int(n))))
    parts.append(md_table(["Table", "Granularity", "Windows", "Rows (FINAL)"], rows))

    parts += ["### `gdelt.rising_topics(granularity='1h', n=10)` (serving-side answer)", ""]
    r = ch("SELECT window_start, subject_type, subject, observed, expected, lift, zscore, "
           "is_burst FROM gdelt.rising_topics(granularity = '1h', n = 10)")
    parts.append(md_table(["Window", "Type", "Subject", "Observed", "Expected", "Lift", "z",
                           "Burst"], r) if r else "_No burst scores yet._\n")

    parts += ["### Geographical concentration (24h windows)", ""]
    r = ch("SELECT window_start, events, countries, hhi, effective_countries, top_country, "
           "top_share FROM gdelt.geo_concentration WHERE granularity = '24h' "
           "ORDER BY window_start")
    parts.append(md_table(["Day", "Events", "Countries", "HHI", "Effective countries",
                           "Top", "Top share"], r))
    return parts


def latency_section(start):
    parts = ["## End-to-end latency and throughput (live runs)", ""]
    if not start.exists():
        return parts + ["_No live run recorded yet — run `./scripts/run_live_demo.sh`._", ""]
    # First line = start of the run; an optional second line = its end, so batches
    # processed after the run (a later catch-up) stay out of the measurement.
    bounds = start.read_text().split("\n")
    since = "inserted_at >= toDateTime64('{}', 3, 'UTC')".format(bounds[0].strip())
    if len(bounds) > 1 and bounds[1].strip():
        since += " AND inserted_at < toDateTime64('{}', 3, 'UTC')".format(bounds[1].strip())
    stamp = since.split("'")[1]
    r = ch("SELECT record_type, count(), sum(revisions), round(quantile(0.5)(end_to_end_s), 1), "
           "round(quantile(0.95)(end_to_end_s), 1), round(max(end_to_end_s), 1), "
           "round(quantile(0.5)(ingest_to_spark_s), 1), round(quantile(0.5)(spark_to_serving_s), 1) "
           "FROM gdelt.pipeline_latency_batches WHERE {} GROUP BY 1 ORDER BY 1".format(since))
    parts += ["Latest live run (started {} UTC — `scripts/run_live_demo.sh` on Compose, "
              "`k8s/bin/pipeline.sh live-start` on Kubernetes): data not yet in the pipeline "
              "ingested at a fixed pace (or live from GDELT) while the Gold job (`--stream`, "
              "10 s trigger) and burst detection (`--follow`, 20 s trigger) ran continuously. "
              "**One sample per micro-batch and aggregate type**: newest "
              "Kafka publish time among the batch's inputs → its arrival in ClickHouse "
              "(`gdelt.pipeline_latency_batches`).".format(stamp), "",
              md_table(["Record type", "Batches", "Revisions", "E2E p50 (s)", "E2E p95 (s)",
                        "E2E max (s)", "Publish→Spark commit p50 (s)",
                        "Commit→ClickHouse p50 (s)"], r)]
    rr = ch("SELECT record_type, round(quantile(0.5)(end_to_end_s), 1), "
            "round(quantile(0.95)(end_to_end_s), 1) FROM gdelt.pipeline_latency "
            "WHERE {} GROUP BY 1 ORDER BY 1".format(since))
    parts += ["Reading the split: *publish→commit* = waiting for the next trigger + "
              "aggregation (`updated_at` is taken at batch start); *commit→ClickHouse* = "
              "Iceberg MERGE (runs before the changelog is emitted) + Kafka + the 1 s "
              "Kafka-engine flush — the MERGE dominates, largest for the topic query. "
              "Per-revision quantiles (`gdelt.pipeline_latency`) are NOT a latency measure for "
              "bursts: a re-score rewrites every subject of a touched window, most with no "
              "new input and an old `max_ingest_ts`:", "",
              md_table(["Record type", "Per-revision p50 (s)", "Per-revision p95 (s)"], rr)]
    r = ch("SELECT query, count(), sum(num_input_rows), round(avg(processed_rows_per_sec)), "
           "round(quantile(0.5)(trigger_ms) / 1000, 1), round(quantile(0.95)(trigger_ms) / 1000, 1), "
           "max(kafka_lag), max(state_rows) "
           "FROM gdelt.stream_progress WHERE num_input_rows > 0 AND {} "
           "GROUP BY 1 ORDER BY 1".format(since.replace("inserted_at", "ts")))
    if r:
        parts += ["### Streaming progress during the live run (`gdelt.stream_progress`)", "",
                  "`num_input_rows` counts rows after the 3-granularity expansion for Gold "
                  "queries. The burst job's trigger duration (~20 s) is at its 20 s interval: "
                  "re-scoring the touched 24 h windows (~19k subjects each) dominates — "
                  "the window-size/latency trade-off W10 will quantify.", "",
                  md_table(["Query", "Batches", "Input rows", "Avg rows/s",
                            "Trigger p50 (s)", "Trigger p95 (s)", "Max Kafka lag",
                            "Max state rows"], r)]
    return parts

def main() -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Assemble the W6/W7 analytics report")
    ap.add_argument("--validate", default=str(ROOT / "docs/.w6_validate.md"),
                    help="validate_w6.py Markdown output")
    ap.add_argument("--start-ts", default=str(ROOT / "docs/.w7_live/start_ts"),
                    help="file holding the UTC start time of the live run")
    ap.add_argument("--out", default=str(ROOT / "docs/analytics_report.md"))
    args = ap.parse_args()
    validate = Path(args.validate)
    parts = ["# Analytics, Serving & Dashboard Report — Weeks 6–7", "",
             "<!-- Generated by src/analytics/report_w6.py at {} — regenerate with "
             "scripts/run_analytics_report.sh -->".format(
                 datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")),
             DESIGN, "## Validation (Spark over Iceberg)", ""]
    parts.append(validate.read_text() if validate.exists()
                 else "_Run scripts/run_analytics_report.sh to generate._\n")
    try:
        parts += serving_section() + latency_section(Path(args.start_ts))
    except Exception as e:  # noqa: BLE001
        parts += ["_ClickHouse unavailable at {}: {}_".format(CH, e)]
    parts += ["## Reproduce", "", "```bash",
              "./scripts/run_ingestion.sh 2024-01-01          # … per day, or the producer with --end-date",
              "./scripts/build_silver.sh && ./scripts/build_gkg_silver.sh",
              "./scripts/run_streaming.sh                      # Gold incl. geo + topic",
              "./scripts/run_bursts.sh --all --top 15          # burst scores + answer",
              "./scripts/run_live_demo.sh 2024-01-08 30 48     # live latency run",
              "./scripts/run_analytics_report.sh               # this report",
              "```", ""]
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(parts))
    print("Report: {}".format(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
