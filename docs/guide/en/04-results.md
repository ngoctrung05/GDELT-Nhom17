# 4. Reading the data, dashboards and reports

Commands are given for Kubernetes (`k8s/bin/…`, guides 2–3) with the Docker
Compose equivalent where it differs (guide 1).

## 4.1 Where the data lives

| Layer | Kubernetes (GKE) | Docker Compose | Content |
|---|---|---|---|
| Raw zone | `gs://<project>-gdelt-raw/gdelt/v2/{events,gkg}/YYYY/MM/DD/<slot>.zip` | LocalStack `s3://gdelt-raw/…` | Original GDELT zips, write-once, sha256 in metadata |
| Kafka | topics `gdelt-events-raw`, `gdelt-gkg-raw`, `gdelt-aggregates-gold`, `gdelt-bursts` | same | Envelopes (raw), aggregate and burst changelogs |
| Silver (Iceberg) | `gs://<project>-gdelt-lake/warehouse/silver/…` | `s3://gdelt-lake/warehouse/silver/…` | `gdelt_events` (1 row/event), `gdelt_gkg` (1 row/article) |
| Gold (Iceberg) | `…/warehouse/gold/…` | same | windowed aggregates + `gdelt_burst_scores` |
| Serving | ClickHouse `gdelt.*` | same | tables queried by Grafana |
| Checkpoints | `gs://<project>-gdelt-lake/checkpoints/` | volume `spark-checkpoints` | streaming offsets + state |

Browse and measure:

```bash
gcloud storage ls gs://<project>-gdelt-raw/gdelt/v2/gkg/2024/01/
gcloud storage du -s gs://<project>-gdelt-raw gs://<project>-gdelt-lake
k8s/bin/status.sh                       # Kafka message counts, ClickHouse rows/size
```

**Processed data volume for the report.** GDELT ships zipped CSV; the
uncompressed size is ≈ 3.1 × the zipped size (measured). Report both:
`zipped = gcloud storage du -s gs://…-raw` and `uncompressed ≈ 3.1 × zipped`,
plus the row counts from the data-quality report.

## 4.2 Grafana dashboard

Open with `k8s/bin/port-forward.sh` → <http://localhost:3000> (Compose:
directly). Dashboard *GDELT Global News Event Stream* (home page).

Controls (top left): **Window** = which aggregate granularity the panels read
(`15m`, `1h`, `24h`); **Subjects** = subject types in the rising-topics table.
The time picker selects **event time** (when GDELT published the news), so for
backfilled data choose the 2024 dates; for live data choose *Last 24 hours*.

| Row | Panel | How to read it |
|---|---|---|
| 1 | Events / News articles | totals in the selected range (exact distinct events, GKG articles) |
| 1 | Bursts in latest window | number of subjects flagged as bursts in the newest scored window |
| 1 | Latest window | newest window present — moves forward during replay/live |
| 1 | End-to-end latency p50 / p95 | last 3 h of wall-clock time: Kafka publish → visible in ClickHouse |
| 2 | Event counts by country | top 8 countries per window; spikes = news attention to a country |
| 2 | Event-category distribution | CAMEO root categories (statements, protests, fights, …) |
| 3 | **Rising topics** | the required function: subjects whose share rose most vs their baseline. `observed` vs `expected` articles, `lift` = ratio, `z` = standard deviations above normal, `burst` = passes all thresholds |
| 3 | Where the news happens | map of 1° cells, bubble size = events |
| 4 | Media attention: top themes | share of articles per theme over time (generic taxonomy themes hidden) |
| 4 | Bursts per window | how many subjects burst, stacked by type — spikes mark big news moments |
| 5 | Geographical concentration | *effective number of countries* (1/HHI): low = coverage focused on few countries; top country's share |
| 6 | Latency / processing rate / ingest rate / lag | pipeline health in wall-clock time (last 3 h) |

For the report: panel menu → *Share → Snapshot* or *Inspect → Data → Download
CSV*; screenshots of the replay demo are the evidence for "an emerging event
becomes visible on the dashboard".

## 4.3 Query the serving layer (ClickHouse)

```bash
k8s/bin/ch.sh "<SQL>"          # Compose: docker exec gdelt-clickhouse clickhouse-client --query "<SQL>"
k8s/bin/ch.sh                  # interactive
```

Always use `FINAL` (or the views) on the `*_agg`/`burst_scores` tables: they
are ReplacingMergeTree tables where the newest revision of a key wins.

```sql
-- The required function: rising topics in the latest 1-hour window
SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20);

-- … in a specific window
SELECT subject_type, subject, observed, round(expected,1) AS expected,
       round(lift,2) AS lift, round(zscore,2) AS z, is_burst
FROM gdelt.burst_scores FINAL
WHERE granularity = '1h' AND window_start = '2024-01-07 23:00:00'
ORDER BY zscore DESC LIMIT 20;

-- Events per country per day
SELECT toDate(window_start) AS day, country, distinct_events
FROM gdelt.gold_country_agg FINAL
WHERE granularity = '24h' ORDER BY day, distinct_events DESC LIMIT 50;

-- A theme's attention over time (share of all articles)
SELECT t.window_start, t.doc_count, round(t.doc_count / tot.doc_count, 4) AS share
FROM gdelt.gold_topic_agg AS t FINAL
JOIN (SELECT window_start, doc_count FROM gdelt.gold_topic_agg FINAL
      WHERE granularity = '1h' AND topic_type = 'total') AS tot USING window_start
WHERE t.granularity = '1h' AND t.topic_type = 'theme' AND t.topic = 'ELECTION'
ORDER BY t.window_start;

-- Geographical concentration per day
SELECT window_start, effective_countries, top_country, top_share
FROM gdelt.geo_concentration WHERE granularity = '24h' ORDER BY window_start;

-- End-to-end latency per aggregate type (one sample per micro-batch)
SELECT record_type, count() AS batches,
       round(quantile(0.5)(end_to_end_s), 1) AS p50_s, round(quantile(0.95)(end_to_end_s), 1) AS p95_s
FROM gdelt.pipeline_latency_batches
WHERE inserted_at > now() - INTERVAL 6 HOUR GROUP BY record_type;

-- Spark throughput and lag per query
SELECT query, count() AS batches, round(avg(processed_rows_per_sec)) AS rows_per_s,
       max(kafka_lag) AS max_lag, max(state_rows) AS state_rows
FROM gdelt.stream_progress WHERE num_input_rows > 0 GROUP BY query;
```

HTTP access (scripts, notebooks): with `port-forward.sh` running,
`curl -u gdelt:<CLICKHOUSE_PASSWORD> 'http://localhost:18123/' --data-binary "SELECT 1"`.

## 4.4 Query the lake (Iceberg via Spark SQL)

```bash
k8s/bin/spark-job.sh tools/lake_query.py "SHOW TABLES IN lake.gold"
./scripts/lake_query.sh "SHOW TABLES IN lake.gold"            # Compose
```

Examples (one argument per statement):

```sql
SELECT count(*), min(event_time), max(event_time) FROM lake.silver.gdelt_events
SELECT pub_date, count(*) FROM lake.silver.gdelt_gkg GROUP BY 1 ORDER BY 1
SELECT explode(themes) AS theme, count(*) AS n FROM lake.silver.gdelt_gkg GROUP BY 1 ORDER BY n DESC LIMIT 20
DESCRIBE TABLE lake.silver.gdelt_gkg
-- Iceberg metadata: every commit of a table (one per micro-batch MERGE)
SELECT committed_at, snapshot_id, operation, summary['added-records'] FROM lake.gold.gdelt_window_country_counts.snapshots ORDER BY committed_at DESC LIMIT 10
```

Silver keeps flagged rows: filter `WHERE is_valid` for clean data, inspect
`dq_flags` for the reasons.

## 4.5 The generated reports

Kubernetes: `k8s/bin/reports.sh` writes to `docs/cluster/` (it refreshes
Silver first, so records that arrived through the live/replay stream are
reconciled too; `--no-silver` skips that). Every report also gets a
Vietnamese copy next to it (`<name>.vi.md`, `src/common/report_vi.py`). Compose: the
`scripts/run_*_report.sh` scripts write to `docs/`.

| File | Sections | What "good" looks like |
|---|---|---|
| `data_quality_report.md` | raw-zone inventory per day; Silver row counts, duplicates, validity, flags, timestamp checks, country codes, null rates; GKG profile (top themes/persons/orgs, daily volume) | 0 duplicate keys, ≈ 100% valid, one raw file per slot |
| `gold_validation.md` | Events Gold ↔ Silver per granularity, top-5 countries, category totals | every row `OK`, `EXACT`, `MATCHES` |
| `analytics_report.md` | design; topic and geo reconciliation; burst-score recomputation; rising topics per granularity; serving row counts; live latency + streaming progress | reconciliation `OK`; recomputation `OK`; latency table filled after a live/replay run |
| `experiments/scaleout-*/results.md` | executors, wall, processing time, speedup, events/s | speedup grows with executors (sub-linear is expected: shuffles, Kafka partitions = 3/6, MERGE on the driver) |
| `experiments/fault-*/report.md` | timeline, driver recovery seconds, replay evidence, batches around the kill, reconciliation | recovery ≈ 30–60 s; `replay=N` (a batch re-run); reconciliation still EXACT |

### Interpreting the fault report (processing semantics)

* The replay table shows what the new driver found in the checkpoint, e.g.
  `last_planned=2 last_committed=1 replay=2`: batch 2 had been planned
  (offsets written) but not committed when the driver died, so the new driver
  re-ran batch 2 with the same Kafka offsets → the source is
  **at-least-once**. (Measured on k3d: driver recovery 33 s, `replay=2`.)
* Reconciliation still **EXACT** = the replay did not double count, because
  every sink is an idempotent upsert (Iceberg `MERGE` on the window key,
  ClickHouse `ReplacingMergeTree`) → **effectively exactly-once results at
  rest**.
* Executor kill: tasks re-run on the replacement executor; usually no visible
  gap. Broker kill: leaders move to in-sync replicas (RF 3, min ISR 2); no
  acknowledged record is lost.

## 4.6 Mapping evidence to the final report

| Report section | Evidence |
|---|---|
| Architecture & streaming design (15%) | `docs/architecture.md` |
| Ingestion pipeline (15%) | raw-zone inventory, backfill logs, `kafka_offsets` ingest rate |
| Storage & data model (10%) | architecture §3, DESCRIBE outputs, data-quality report |
| Streaming correctness (20%) | `gold_validation.md`, `analytics_report.md` reconciliation, watermark results (`streaming_report.md`) |
| Analytics (10%) | rising-topics tables, Grafana screenshots, burst panel |
| Throughput & scalability (15%) | `scaleout-*/results.md`, `stream_progress` queries |
| Fault tolerance (10%) | `fault-*/report.md` |
| Dashboard, report, presentation (5%) | Grafana screenshots of the replay demo |
