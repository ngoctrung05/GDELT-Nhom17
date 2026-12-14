# Global News Event Stream Analytics with GDELT

**English** | [Tiếng Việt](README.vi.md)

A streaming big-data pipeline over the GDELT 2.0 news feeds: GDELT 2.0
**Events + GKG** ingestion (backfill, live follow, paced replay) into an
immutable raw zone and Kafka; validated Iceberg **Silver** tables; Spark
Structured Streaming **Gold** event-time windows (15 min / 1 h / 24 h) for
country counts, CAMEO categories, a geo grid and GKG themes/persons/
organizations; **burst detection** against a historical baseline with the
required *rising topics* function; ClickHouse serving; end-to-end
latency/throughput instrumentation; and a provisioned **Grafana** dashboard.
Runs on Docker Compose (laptop) and on **Kubernetes** — k3d locally and
**Google Kubernetes Engine**, where the full dataset was processed (`k8s/`).

**How to run it yourself:** [`docs/guide/`](docs/guide/README.md) — English and
Vietnamese guides from local setup to renting GKE, the run plan, experiments,
and reading the data and reports.

## Results on GKE (December 2026)

Cluster: GKE, 4 × e2-standard-4; Kafka 3 brokers (KRaft, RF 3, min ISR 2);
raw zone, Iceberg warehouse and Spark checkpoints on Google Cloud Storage;
Workload Identity throughout (no service-account keys).

| | |
|---|---|
| Data | 8 weeks of GDELT 2.0, 2024-01-01 → 2024-02-25: 5,376 slots per feed, **32.27 GB** raw zone (GKG 31.8 GB) |
| Silver | **7,140,847** events (0 duplicate keys, 302 flagged rows, rest valid) · **7,855,564** GKG articles |
| Gold | 15m / 1h / 24h windows for country, category, geo cells and topics (theme 186 M, person 25.8 M, organization 18.7 M assignments) |
| Bursts | scored 8.85 M / 5.34 M / 2.55 M subject-windows → 630,839 / 343,116 / 80,477 bursts (15m / 1h / 24h) |
| Correctness | Gold ↔ Silver reconciliation **exact** for every granularity (events, topics, geo); burst scores independently recomputed in Python: OK |
| After replay + live (12 Dec) | raw zone **35.13 GB**; **7,815,135** events and **8,543,365** articles; Gold ↔ Silver still **exact** after the replay, two executor OOM restarts, the ClickHouse kill and the live run |
| Scale-out | Events aggregates over the full backlog: 1 → 2 → 4 executors = 68 → 38 → 27 min, speedup **1.8× / 2.56×** (1,742 → 4,460 events/s) |
| Fault tolerance | executor, driver and Kafka-broker kills (×2): first batch committed **155–159 s** after the driver kill, one batch replayed, reconciliation still exact · ClickHouse pod kill: queries back after **28 s**, no rows lost |
| Paced replay (45×) | 192 slots per feed, 644 K records; E2E latency p50 55–121 s, p95 70–204 s in steady state (p95 up to 1,086 s over the whole run, which includes two executor OOM restarts) |
| Live GDELT (2 h) | Kafka → ClickHouse p50 / p95: country 68 / 73 s, topic 78 / 108 s, bursts 134 / 193 s (6–7 batches per Gold aggregate, 36 for bursts) |

Reports (each with a Vietnamese `.vi.md` copy):
[data quality](docs/cluster/data_quality_report.md) ·
[Gold validation](docs/cluster/gold_validation.md) ·
[analytics, bursts, serving](docs/cluster/analytics_report.md) ·
[scale-out](docs/cluster/experiments/scaleout-20261209-1551/results.md) ·
[fault injection](docs/cluster/experiments/fault-20261209-2349/report.md) ·
[all experiments](docs/experiment_scenarios.md).

## Architecture

```
GDELT ──producer/replay──► raw zone S3/GCS (write-once) lake.silver.gdelt_events / gdelt_gkg
  Events + GKG   └────────► Kafka ──Spark──► Iceberg ──► (validated, deduped)
                             │
                             └─Structured Streaming─► lake.gold.* ─changelog─► ClickHouse ─► Grafana
                               country/category/geo/topic        │              gold_*_agg
                               15m/1h/24h windows                 └─bursts─────► burst_scores
                                                                   (baseline z)  rising_topics()
```

## Documentation

| Document | Content |
|---|---|
| [`docs/guide/`](docs/guide/README.md) | **Run guides (EN/VI)**: local, k3d, GKE, reading results |
| [`docs/cluster/`](docs/cluster/) | **Evidence from the GKE run** (EN + `.vi.md`): data quality, Gold validation, analytics, experiments — `k8s/bin/reports.sh` |
| [`docs/architecture.md`](docs/architecture.md) | Architecture, technology decisions, data model, semantics, capacity, deployment |
| [`docs/project_brief.md`](docs/project_brief.md) | Assignment requirements and grading |
| [`docs/data_quality_report.md`](docs/data_quality_report.md) | Raw zone + Silver (events, GKG) data quality — `scripts/run_dq_report.sh` |
| [`docs/streaming_report.md`](docs/streaming_report.md) | W5 Gold reconciliation, watermark sensitivity, throughput sweep — `scripts/run_streaming_validation.sh` |
| [`docs/analytics_report.md`](docs/analytics_report.md) | W6–W7 topic/geo/burst validation, rising topics, serving, latency — `scripts/run_analytics_report.sh` |

## Components

| Component | File / Directory | Purpose |
|-----------|------------------|---------|
| Docker Compose | `docker-compose.yml` | Kafka (KRaft, dual listeners), LocalStack S3, Iceberg catalog (Postgres), Spark, ClickHouse |
| Bucket bootstrap | `docker/localstack/init/` | Creates `gdelt-raw` (versioned) + `gdelt-lake` on startup |
| GDELT Producer | `src/ingestion/gdelt_producer.py` | Downloads GDELT 2.0 **Events** (61 cols) + **GKG** (27 cols, slim Kafka projection) per 15-min slot, archives to raw zone, publishes to `gdelt-events-raw` / `gdelt-gkg-raw`; `--latest`, `--follow` (live tail with 404 retry), `--max-rate` throttle |
| Replay | `src/ingestion/replay.py` | Paced raw-zone → Kafka replay (`--slot-seconds`, `--max-rate`) — simulated live updates for demos and throughput experiments |
| Ingest image | `docker/ingest/Dockerfile` + compose `ingest` | Same producer/replay containerized (K8s-ready); `--profile live` runs the follower |
| Raw archiver | `src/storage/raw_archive.py` | Write-once S3 upload with sha256 + source-URL metadata |
| Column contract | `src/common/gdelt_columns.py` | Single source of truth for the 61 Events + 27 GKG fields, envelopes, feed registry + raw key layout |
| Shared plumbing | `src/common/pipeline.py` | One Spark/lake config, one envelope parser, one `event_parts` time derivation |
| Silver builder | `src/silver/silver_job.py` | Kafka → typed/validated/deduped Iceberg table via streaming + `MERGE INTO` |
| GKG Silver | `src/silver/gkg_silver_job.py` + `scripts/build_gkg_silver.sh` | `gdelt-gkg-raw` → `lake.silver.gdelt_gkg` (one row per article: themes/persons/orgs arrays, locations structs, tone; flagged + MERGE-deduped) |
| Validation rules | `src/silver/validators.py` | ISO/FIPS allow-lists, CAMEO roots, envelope schema |
| DQ report | `src/silver/dq_report.py`, `src/storage/raw_inventory.py`, `src/silver/report_merge.py` | Ad-hoc validation queries → `docs/data_quality_report.md` |
| Gold streaming | `src/streaming/window_aggregations.py` | Kafka → 15m/1h/24h event-time windows (country, CAMEO category, 1° geo cells, GKG themes/persons/orgs) → Iceberg Gold + Kafka changelog; RocksDB state; `--backfill` batch cross-check, `--reset`, `--only` |
| Burst detection | `src/analytics/burst_detection.py` + `scripts/run_bursts.sh` | Volume-normalized share z-score vs the previous 24 h / 7 d / 28 d of windows → `lake.gold.gdelt_burst_scores` + `gdelt-bursts`; `--follow` re-scores live; `--top N` answers *which topics increased most strongly* |
| Metrics | `src/common/metrics.py`, `src/monitoring/kafka_lag.py` | Spark progress (rows/s, lag, state) + Kafka offsets → ClickHouse |
| Dashboard | `docker/grafana/` | Grafana 11.3 + ClickHouse plugin, provisioned (`build_dashboard.py` generates the JSON) — http://localhost:3000 |
| W6/W7 report | `src/analytics/validate_w6.py`, `report_w6.py`, `scripts/run_analytics_report.sh` | Topic/geo reconciliation, independent burst recomputation, serving checks, latency → `docs/analytics_report.md` |
| Live demo | `scripts/run_live_demo.sh` | Continuous Gold + bursts + lag monitor + paced ingestion of a new day → end-to-end latency |
| Gold validation | `src/streaming/validate_gold.py`, `src/streaming/report_week5.py` | Gold↔Silver reconciliation + watermark sensitivity → `docs/streaming_report.md` |
| ClickHouse serving | `docker/clickhouse/init/*.sql`, `scripts/apply_clickhouse_schema.sh` | Kafka engine queues → ReplacingMergeTree Gold/geo/topic/burst tables; views `rising_topics(granularity, n)`, `geo_concentration`, `pipeline_latency`; network user `gdelt` |
| Topic Script | `scripts/create_topics.sh` | Creates Kafka topics with retention (gold at 6 partitions) |
| Ingestion Script | `scripts/run_ingestion.sh` | Archive + produce one UTC day (96 files) or `latest` (`GDELT_ARCHIVE=0` skips raw, `GDELT_MAX_FILES=N` samples) |
| Silver Script | `scripts/build_silver.sh` | Runs the Silver builder in the Spark container |
| Streaming Script | `scripts/run_streaming.sh` | Runs the Gold job (streaming or `--backfill`) |
| Report Script | `scripts/run_dq_report.sh` | Regenerates the data-quality report |
| Streaming Validation | `scripts/run_streaming_validation.sh` | wm15 watermark sensitivity + throughput sweep + reconciliation → report |
| Lake Reset | `scripts/reset_lake.sh` | Purge catalog registrations after object-store state loss |
| Week-4 demo | `scripts/demo_week4.sh` | End-to-end: stack → topics → ingest → Silver → report |
| Week-5 demo | `scripts/demo_week5.sh` | End-to-end: stack → ingest → Silver → Gold (stream + backfill) → ClickHouse check |
| Kubernetes | `k8s/` (kustomize base + overlays `k3d`, `gke`; scripts in `k8s/bin`, `k8s/gke`, `k8s/k3d`) | Same pipeline as Jobs/StatefulSets: `deploy.sh`, `ingest-job.sh`, `pipeline.sh batch\|live-start\|live-stop`, `spark-job.sh`, `reports.sh`, `exp-scaleout.sh`, `exp-fault.sh`, `pause.sh`/`resume.sh` |
| Report translation | `src/common/report_vi.py` | Vietnamese copies (`<name>.vi.md`) of the generated reports |
| Flink SQL Skeleton | `src/streaming/gdelt_aggregations.sql` | Example Flink SQL source/sink and aggregate query (W8 comparison target) |

## Quick Start — Kubernetes (GKE)

Full walkthrough: [`docs/guide/en/03-gke.md`](docs/guide/en/03-gke.md).

```bash
cp k8s/config.example.env k8s/config.env          # TARGET=gke, project, region…
k8s/gke/00-setup-project.sh && k8s/gke/10-create-cluster.sh && k8s/gke/20-build-push.sh
k8s/bin/deploy.sh                                 # Kafka, catalog, ClickHouse, Grafana, topics
k8s/bin/ingest-job.sh -d -n backfill --start-date 2024-01-01 --end-date 2024-01-28 --skip-existing
k8s/bin/pipeline.sh batch                         # Silver → Gold → bursts
k8s/bin/reports.sh                                # → docs/cluster/*.md (+ .vi.md)
k8s/bin/exp-scaleout.sh ; KILL_BROKER=1 k8s/bin/exp-fault.sh
k8s/bin/pipeline.sh live-start                    # live GDELT (after all history is processed)
k8s/gke/pause.sh                                  # no VM cost while idle; resume.sh to continue
```

## Quick Start — local (Docker Compose)

Requirements: Linux, macOS or Windows + WSL2; Docker Engine 24+ with Compose v2;
Python 3.10+; git; 12 GB RAM (about 8 GB free); ports 9092, 4566, 8123 and 3000 unused.
Run every command from the repository root.

To check the whole pipeline quickly, run only the `GDELT_MAX_FILES=4` command in step 2
(one hour of data), then steps 3–8. One hour is not enough history for a baseline, so no
window is flagged as a burst. Details and common errors:
[`docs/guide/en/01-local.md`](docs/guide/en/01-local.md).

```bash
git clone https://github.com/ngoctrung05/GDELT-Nhom17.git gdelt && cd gdelt

# 0. Start the stack (Kafka :9092, LocalStack S3 :4566, ClickHouse :8123,
#    Grafana :3000; catalog/Spark are internal)
docker compose up -d

# 1. Python env + topics (auto-create is OFF, so topics must be created first)
python3 -m venv .venv && .venv/bin/pip install -r src/ingestion/requirements.txt
./scripts/create_topics.sh

# 2. Ingest a UTC day (96 x 15-min slots, Events + GKG): raw zip → S3, rows → Kafka
./scripts/run_ingestion.sh 2024-01-01
GDELT_MAX_FILES=4 ./scripts/run_ingestion.sh 2024-01-01   # first hour only
GDELT_FEEDS=events ./scripts/run_ingestion.sh 2024-01-01  # Events only
./scripts/run_ingestion.sh latest                         # newest 15-min slot
./scripts/run_ingestion.sh follow                         # live tail (Ctrl-C)
# Simulated live stream from the raw zone (60 s per 15-min slot = 15x):
.venv/bin/python src/ingestion/replay.py --start 2024-01-02 --slot-seconds 60

# 3. Build Silver (Iceberg) from the Kafka topics — exits when drained
./scripts/build_silver.sh          # Events; add --rebuild to re-materialize rows
./scripts/build_gkg_silver.sh      # GKG articles (checkpointed, incremental)

# 4. Data-quality report (raw inventory + Silver validation → docs/)
./scripts/run_dq_report.sh

# 5. Gold aggregates: event-time windows (15m/1h/24h) -> lake.gold.* +
#    Kafka changelog; --backfill re-lands the same windows via the batch
#    path (stream == backfill is the cross-check)
./scripts/run_streaming.sh
./scripts/run_streaming.sh --backfill

# 6. Streaming evidence -> docs/streaming_report.md (watermark sensitivity,
#    throughput sweep, Gold<->Silver reconciliation, ClickHouse counts)
./scripts/run_streaming_validation.sh

# 7. Bursts + the required function (latest window per granularity)
./scripts/run_bursts.sh --all --top 15
#    or on the serving layer:
#    SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20)

# 8. Dashboard: http://localhost:3000 (anonymous viewer; admin/admin)

# 9. Live run + end-to-end latency (a day not yet ingested, 30 s per slot)
./scripts/run_live_demo.sh 2024-01-08 30 48
./scripts/run_analytics_report.sh        # -> docs/analytics_report.md
```

Or everything at once: `./scripts/demo_week4.sh 2024-01-01 2024-01-02`
(through Silver), `./scripts/demo_week5.sh` (through Gold + ClickHouse), or
`./scripts/run_live_demo.sh 2024-01-08 30 48` (continuous Gold + bursts over a
paced new day, with the latency summary) after a backfill of the days before.

Resource note: the full local stack plus one Spark job needs ~6–8 GB RAM
(Kafka ~1 GB, ClickHouse ~0.5 GB, Spark driver 3 GB); the live demo runs two
Spark drivers (3 GB + 2 GB).

Notes:

* Host tools talk Kafka at `localhost:9092`; **containers must use `kafka:29092`**
  (dual EXTERNAL/INTERNAL listeners). S3 goes through the same split:
  host `http://localhost:4566` vs container `http://s3:4566`.
* Multi-day backfill: `.venv/bin/python src/ingestion/gdelt_producer.py
  --start-date 2024-01-01 --end-date 2024-01-07`.
* Re-ingesting a slot is safe end-to-end: the raw zone refuses overwrites
  (conflict logged), and Silver's `MERGE INTO` keeps `globaleventid` unique per
  publication date — verified by replay. The same
  idempotency extends to Gold (`MERGE` + `ReplacingMergeTree` upserts), which
  is why stream-then-backfill lands identical values.
* ClickHouse serving is automatic once the stack is up: the Kafka-engine
  queue consumes `gdelt-aggregates-gold` into `gdelt.gold_*_agg`.
* **Event time = GDELT 2.0 `dateadded`** (UTC 15-minute publication slot),
  so 15-min/1-hour windows measure news attention with real intra-day
  resolution. `sqldate` (day the event occurred) is kept as `occurred_date`;
  `fractiondate` is a decimal-year function of `sqldate`
  (`year + ((month-1)*30+day)/365`), **not** a time of day. (Until the
  correction, W3–W5 ingested GDELT 1.0 daily files and mis-read
  `fractiondate` as a day fraction.)

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP` | `localhost:9092` (host) / `kafka:29092` (container) | Kafka bootstrap |
| `KAFKA_CONTAINER` | `gdelt-kafka` | Container name for Kafka CLI |
| `KAFKA_TOPIC` | `gdelt-events-raw` | Target/source topic |
| `GDELT_ARCHIVE` | `1` | `run_ingestion.sh` raw-zone archiving toggle |
| `GDELT_MAX_FILES` | `0` (all 96) | `run_ingestion.sh` cap on 15-min files per run |
| `GDELT_FEEDS` | `events,gkg` | Feeds the producer/replay ingest |
| `KAFKA_GKG_TOPIC` | `gdelt-gkg-raw` | GKG raw topic (6 partitions) |
| `S3_ENDPOINT_URL` | `http://localhost:4566` | S3 endpoint (LocalStack; swap for real S3/MinIO) |
| `S3_ACCESS_KEY_ID` / `S3_SECRET_ACCESS_KEY` | `test` / `test` | S3 credentials |
| `S3_RAW_BUCKET` | `gdelt-raw` | Immutable raw-zone bucket |
| `LAKE_CATALOG_URI` | `jdbc:postgresql://lake-catalog:5432/iceberg` | Iceberg JdbcCatalog (Postgres) |
| `LAKE_CATALOG_USER` / `LAKE_CATALOG_PASSWORD` | `iceberg` | Catalog credentials |
| `LAKE_WAREHOUSE` | `s3://gdelt-lake/warehouse` | Iceberg warehouse location |
| `SILVER_GROUP_ID` | `gdelt-silver-builder` | Silver builder consumer group |
| `SILVER_MAX_PER_TRIGGER` | `2000000` | Per-micro-batch record cap |
| `STREAM_STARTING_OFFSETS` | `earliest` | Stream/backfill starting offsets |
| `GOLD_TOPIC` | `gdelt-aggregates-gold` | Aggregate changelog topic (6 partitions) |
| `GOLD_GROUP_PREFIX` | `gdelt-gold` | Prefix for per-window-stream consumer groups |
| `GOLD_CHECKPOINT_BASE` | `/opt/spark/checkpoints` | Named-volume checkpoint root |
| `GOLD_WATERMARK` | `48 hours` | Event-time watermark (wide for backfill replay) |
| `GOLD_MAX_PER_TRIGGER` | `500000` | Per-trigger source-offset budget (honored even under `availableNow`: 25k cap → 32 data batches over the 7.5-day backlog) |
| `GOLD_TABLE_SUFFIX` | *(empty)* | Suffix for experiment table clones (`_wm15`, `_tune*`) |
| `GOLD_OUTPUT_MODE` | `update` | Streaming output mode (`update`/`complete`) |
| `GOLD_ONLY` | *(all)* | Comma list of Gold queries to run (`country,category,geo,topic`) |
| `SPARK_STATE_STORE` | `rocksdb` | Streaming state provider (`rocksdb` / anything else = HDFS-backed) |
| `BURST_MIN_COUNT` / `BURST_Z` / `BURST_LIFT` | `0` (=5/10/30) / `3.0` / `3.0` | Burst thresholds |
| `BURST_BASELINE_15M` / `_1H` / `_24H` | `96` / `168` / `28` | Baseline length in windows |
| `CLICKHOUSE_PASSWORD` | `gdelt` | Password of the ClickHouse network user `gdelt` |
| `METRICS_ENABLED` | `1` | Spark progress → `gdelt.stream_progress` |

## Next Steps

- **Flink vs Spark comparison** from `src/streaming/gdelt_aggregations.sql`
  (source DDL already reads the nested envelope v2).
- **Scaling further**: more Kafka partitions (`gdelt-events-raw` has 3, which
  caps source parallelism) and larger micro-batches to amortize the per-batch
  checkpoint/MERGE cost seen in the scale-out results.
