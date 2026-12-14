# Architecture — Global News Event Stream Analytics with GDELT

*[Tiếng Việt](architecture.vi.md)*

> **Business question.** How can a distributed streaming platform identify
> emerging events and significant changes in global news attention with low
> processing latency and correct recovery behavior?

This document describes the system, the reasoning behind each major choice, the
data model, the processing semantics, measured capacity, and the deployment.
The same code runs on Docker Compose (one machine) and on Kubernetes (k3d and
GKE). Sections 7 and 8 keep the measurements of the one-machine setup; the GKE
results are in [experiment_scenarios.md](experiment_scenarios.md) and
[cluster/](cluster/).

---

## 1. End-to-end flow

```mermaid
flowchart LR
  subgraph Source
    G[GDELT 2.0<br/>15-min Events + GKG files<br/>lastupdate.txt]
  end
  subgraph Ingestion
    P[gdelt_producer.py<br/>backfill / --follow / --slot-seconds]
    R[replay.py<br/>paced raw-zone replay]
  end
  subgraph Storage
    S3[(S3 raw zone<br/>gdelt-raw, write-once)]
    K[[Kafka KRaft<br/>gdelt-events-raw · gdelt-gkg-raw]]
    L[(Iceberg lake<br/>gdelt-lake · JdbcCatalog/Postgres)]
  end
  subgraph Processing [Spark Structured Streaming]
    SV[Silver builders<br/>events · GKG articles]
    GD[Gold windows 15m/1h/24h<br/>country · category · geo · topic]
    BD[Burst detection<br/>--follow on Gold changelog]
  end
  subgraph Serving
    KG[[gdelt-aggregates-gold<br/>gdelt-bursts]]
    CH[(ClickHouse<br/>ReplacingMergeTree + views)]
    GF[Grafana dashboard]
  end
  G --> P --> S3
  P --> K
  S3 --> R --> K
  K --> SV --> L
  K --> GD --> L
  GD --> KG
  L --> BD --> KG
  BD --> L
  KG --> CH --> GF
```

Reference architecture from the brief: `GDELT → Downloader → Kafka →
Flink/Spark Streaming → Iceberg → Druid/ClickHouse → Dashboard` — implemented
with Spark and ClickHouse.

| Layer | Component | Code / config |
|---|---|---|
| Ingestion | Producer (Events + GKG, backfill, live follow, pacing, resume) | `src/ingestion/gdelt_producer.py`, `docker/ingest/Dockerfile` |
| | Replay from the raw zone | `src/ingestion/replay.py` |
| Raw zone | S3 API (LocalStack locally), write-once, sha256 metadata | `src/storage/raw_archive.py` |
| Message bus | Kafka 3.9 KRaft, dual listeners | `docker-compose.yml`, `scripts/create_topics.sh` |
| Curated | Iceberg Silver (events, GKG articles) | `src/silver/silver_job.py`, `src/silver/gkg_silver_job.py` |
| Stream processing | Gold windows (4 queries) | `src/streaming/window_aggregations.py` |
| Analytics | Burst detection + rising topics | `src/analytics/burst_detection.py` |
| Serving | ClickHouse Kafka engine → ReplacingMergeTree, views | `docker/clickhouse/init/*.sql` |
| Dashboard | Grafana 11.3 + ClickHouse plugin (provisioned) | `docker/grafana/` |
| Observability | Spark progress listener, Kafka lag monitor, latency log | `src/common/metrics.py`, `src/monitoring/kafka_lag.py` |

---

## 2. Technology decisions

| Decision | Choice | Why (and what was rejected) |
|---|---|---|
| Dataset | GDELT **2.0** Events (61 cols) + **GKG 2.1** (27 cols) | 2.0 publishes every 15 min with a full UTC timestamp (`dateadded`), which is what makes 15-minute windows meaningful. GDELT 1.0 daily files (58 cols, date-only) were ingested by mistake in W3–W5 and replaced. GKG adds themes/persons/organizations — required for "emerging themes/entities" — and is ~98% of the data volume. Mentions is optional in the brief and not used yet. |
| Message bus | Kafka (KRaft, single broker locally) | Replayable log with consumer-independent offsets — the basis of replay, backfill and recovery. KRaft removes ZooKeeper. |
| Raw store | S3 API via LocalStack | MinIO stopped public distribution in 2025 (images/binaries 404/410), breaking reproducible builds. Every client uses only the S3 API + `S3_ENDPOINT_URL`, so GCS (S3 interop), MinIO or AWS S3 is a configuration change. |
| Table format | Apache Iceberg v2, JdbcCatalog on Postgres | ACID `MERGE INTO` (idempotent upserts), partitioning by `days(event_time)`, snapshots/time travel; a JDBC catalog avoids running Hive Metastore. |
| Stream engine | Spark Structured Streaming 3.5 | One runtime for batch (Silver build, backfill, burst scoring) and streaming; mature Kafka source and Iceberg sink. Flink is kept as the W8 comparison target (`src/streaming/gdelt_aggregations.sql`). |
| State store | RocksDB (changelog checkpointing) | The topic query keeps ~3×10⁶ (window, topic) groups under a 48 h watermark — too large for the default on-heap HDFS-backed store on a 3 GB driver. |
| Serving | ClickHouse 24.8 | Sub-second aggregations over tens of millions of rows; the Kafka engine consumes the Gold changelog without extra connectors; `ReplacingMergeTree(updated_at)` matches the upsert semantics. Druid would need more services for the same role. |
| Dashboard | Grafana 11.3 | Provisioned as code (datasource + generated JSON), native ClickHouse plugin, geomap panel. |

---

## 3. Data model

### 3.1 Raw zone (immutable)

```
s3://gdelt-raw/gdelt/v2/events/YYYY/MM/DD/YYYYMMDDHHMMSS.export.CSV.zip
s3://gdelt-raw/gdelt/v2/gkg/YYYY/MM/DD/YYYYMMDDHHMMSS.gkg.csv.zip
```

Verbatim zips, write-once (an existing key is never overwritten; versioning
is on as a safety net), metadata `sha256`, `source-url`, `feed`,
`archived-at`. The producer archives **before** publishing, so no downstream
row can exist without its raw origin, and `--skip-existing` can resume a
backfill without duplicating Kafka records.

### 3.2 Kafka topics

| Topic | Partitions | Key | Content |
|---|---|---|---|
| `gdelt-events-raw` | 3 | `globaleventid` | Envelope v2: `{envelope_version, ingest_date, source_file, raw{61 fields}}` |
| `gdelt-gkg-raw` | 6 | `gkgrecordid` | `{envelope_version, feed:"gkg", ingest_date, source_file, raw{10 slim fields}}` (~1.1 KB; GCAM stays in the raw zone) |
| `gdelt-aggregates-gold` | 6 | `<type>\|<window key>` | Upsert changelog of every Gold aggregate revision |
| `gdelt-bursts` | 3 | `burst\|<window key>\|<subject>` | Upsert changelog of burst scores |
| `gdelt-events-silver` | 3 | — | Reserved (Silver lives in Iceberg) |
| `gdelt-aggregates-demo` | 3 | — | Experiment runs, never read by serving |

`source_file` (the 15-minute slot) is the lineage pointer: every Silver row
stores the `raw_s3_key` it came from.

### 3.3 Iceberg lake (`lake` catalog)

| Table | Grain | Partitioning | Notes |
|---|---|---|---|
| `silver.gdelt_events` | event | `days(event_time)` | 75 columns: 61 typed raw + event/occurred dates, lineage, `dq_flags`, `is_valid`; MERGE key `(globaleventid, event_date)` |
| `silver.gdelt_gkg` | article | `days(pub_time)` | themes/persons/organizations arrays, location structs, V2Tone fields, flags; MERGE key `(gkgrecordid, pub_date)` |
| `gold.gdelt_window_country_counts` | granularity × window × country | `days(window_start)` | event_count, exact distinct_events, tone, mentions, Goldstein |
| `gold.gdelt_window_category_counts` | × CAMEO root | 〃 | count, distinct countries, label |
| `gold.gdelt_window_geo_cells` | × 1°×1° cell | 〃 | action-location grid |
| `gold.gdelt_window_topic_counts` | × (topic_type, topic) | 〃 | articles per theme/person/organization + `total` row per window |
| `gold.gdelt_burst_scores` | × (subject_type, subject) | 〃 | share, baseline mean/std, expected, lift, z, is_burst |

Every Gold/burst row carries `updated_at` (Spark batch commit) and
`max_ingest_ts` (newest Kafka publish time among its inputs).

### 3.4 ClickHouse (`gdelt` database)

Kafka-engine queues (`gold_agg_queue`, `burst_queue`) feed materialized views
into `ReplacingMergeTree(updated_at)` tables — `gold_country_agg`,
`gold_category_agg`, `gold_geo_agg`, `gold_topic_agg`, `burst_scores` — so the
latest revision of each key wins, mirroring the Iceberg MERGE. Views:

* `rising_topics(granularity, n)` — the required function (parameterized view);
* `geo_concentration` — Herfindahl index, effective number of countries, top country share;
* `pipeline_latency` / `pipeline_latency_batches` — latency per revision / per micro-batch;
* metrics tables `stream_progress`, `kafka_offsets`.

---

## 4. Time semantics and windows

* **Event time** = the GDELT 15-minute publication slot: Events `dateadded`,
  GKG `date`. Windows therefore measure *news attention*. The day an event
  occurred (`sqldate`) is kept as `occurred_date`; 97.6% of events are
  reported the same day, but re-reports reach back months, which is why
  `sqldate` is not a usable window axis. `fractiondate` is a decimal-year
  function of `sqldate`, not a time of day.
* **Windows**: tumbling 15 min / 1 h / 24 h, produced by one query each via
  explicit union-expansion (Spark aggregates two window columns only at the
  finest granularity).
* **Watermark**: 48 h by default — lossless for backlog replay where
  partitions interleave and old slots are re-sent; the 15-minute watermark
  run in `streaming_report.md` quantifies the trade-off.
* **Event time vs processing time**: `max_ingest_ts` (Kafka CreateTime) and
  `updated_at`/`inserted_at` give processing-time stamps next to every
  event-time window, which is how latency is measured.

---

## 5. Processing semantics and fault tolerance

| Mechanism | Effect |
|---|---|
| Kafka source + Spark checkpoints (named volume `spark-checkpoints`) | Offsets and state commit with each micro-batch; a restarted query resumes from the last committed batch (**at-least-once** reprocessing of the in-flight batch). |
| Deterministic aggregates + **idempotent sinks** (`MERGE INTO` on the window key, keyed upserts → `ReplacingMergeTree`) | Re-processing a batch rewrites the same values → **effectively exactly-once results at rest**. Verified: stream == batch backfill, and a continuous stream resumed from the canonical checkpoints reconciles exactly with Silver (784,721 events incl. the live day). |
| Silver `MERGE` dedup, GKG `dropDuplicatesWithinWatermark` | Replayed/re-ingested records never double count. |
| Staging-count guard in `merge_to_iceberg` | A stale staging snapshot fails the batch (it is retried from the checkpoint) instead of silently merging less — found when Iceberg's catalog cache returned an empty snapshot under concurrency (cache now disabled). |
| Write-once raw zone + replay | Any derived layer can be rebuilt from raw bytes; Kafka retention (7 days) is not the system of record. |

Kill/restart experiments (executor, driver, Kafka broker, ClickHouse) were run
on GKE: the first batch was committed 155–159 s after a driver kill, one batch
was replayed, and the Gold↔Silver reconciliation stayed exact. See
[experiment_scenarios.md](experiment_scenarios.md).

---

## 6. Analytics

* **Counts by country/time and category distribution** — Gold `country`,
  `category`.
* **Emerging themes/entities, media attention** — Gold `topic`; share of
  articles per window.
* **Geographical concentration** — `geo_concentration` (HHI over countries)
  and the 1° cell map.
* **Burst detection** — for subject *s* in window *w*: share
  `p = observed / window_total`; baseline mean/std of `p` over the previous
  96 × 15 min, 168 × 1 h or 28 × 24 h windows (missing = 0, only windows where
  the source had data); binomial noise floor `sqrt(max(μ,1/N)(1−μ)/N)`;
  `z = (p−μ)/max(σ, floor)`, `lift = (obs+1)/(μN+1)`; burst ⇔ observed ≥
  5/10/30, enough baseline, z ≥ 3, lift ≥ 3. Volume normalization keeps the
  daily news cycle from looking like a burst.
* **Required function** — *which topics increased most strongly in the latest
  window relative to historical behavior?* →
  `SELECT * FROM gdelt.rising_topics(granularity='1h', n=20)` or
  `./scripts/run_bursts.sh --latest --top 20`. In `--follow` mode the burst job
  re-scores exactly the windows each Gold changelog micro-batch touched.

---

## 7. Observability and latency (latency: one machine)

* **Latency decomposition** per micro-batch: Kafka publish (`max_ingest_ts`)
  → Spark commit (`updated_at`) → ClickHouse arrival (`inserted_at`, logged by
  a materialized view). Measured on Docker Compose, on a paced live run (20 s per 15-min slot,
  10 s Gold trigger): end-to-end p50 15–17 s / p95 17–24 s for Gold, 27 s /
  39 s for burst scores; the Iceberg MERGE dominates commit→serving.
* **Throughput / lag / state**: Spark `StreamingQueryListener` →
  `gdelt.stream_progress` (rows/s, trigger duration, Kafka lag computed from
  source offsets — Spark does not commit consumer-group offsets — state rows
  and memory); `kafka_lag.py` → `gdelt.kafka_offsets` (ingest rate, ClickHouse
  consumer lag).
* All of it is on the Grafana dashboard (wall-clock panels with a relative
  time override).

---

## 8. Capacity (measured on one machine, 2024-01-01 → 2024-01-08 12:00)

| Quantity | Measured | Per day |
|---|---|---|
| Events | 784,721 | ~105 k |
| GKG articles | 903,019 | ~120 k |
| Raw zone (zipped) | 3.69 GB (GKG 3.64 GB) | ~0.49 GB |
| GKG unzipped (≈3.1× zipped, measured on a sample slot) | ~11 GB | ~1.5 GB |
| Iceberg lake (all tables incl. staging) | 1.14 GB | — |
| Topic Gold rows (Iceberg) | ~8.6 M | ~1.1 M |
| ClickHouse on disk | ~390 MB | — |
| Kafka log | 8.4 GB (Gold changelog 4.1 GB) | — |

The 20 GB processed-data target is ≈ 2 weeks of GKG (unzipped) plus Events;
4 weeks gives comfortable headroom for batch baselines.

**Operational follow-ups found while measuring**

* Iceberg tables never expire snapshots: the per-batch `*_staging`/`*_batch`
  tables are larger than the tables they feed. Add periodic
  `CALL lake.system.expire_snapshots(...)` / `rewrite_data_files`.
* The Gold and burst changelog topics are upsert logs on `cleanup.policy=delete`;
  `compact,delete` would keep only the latest revision per key and cut the
  4 GB changelog to roughly the size of the serving tables.

---

## 9. Deployment

Two deployment forms of the **same images and code**:

| Component | Docker Compose (laptop) | Kubernetes (`k8s/`, k3d or GKE) |
|---|---|---|
| Kafka | 1 container, KRaft, RF 1 | KRaft StatefulSet, combined broker+controller, Parallel pod management; k3d 1 broker, **GKE 3 brokers, RF 3, min ISR 2**, 14-day retention; clients use `kafka:29092` in both |
| Raw zone | LocalStack S3 (ephemeral) | k3d: LocalStack; **GKE: GCS bucket (versioned)** via the Google Cloud Storage client (`RAW_STORE=gcs`, same write-once/metadata contract) |
| Iceberg warehouse | LocalStack, S3FileIO | k3d: LocalStack; **GKE: GCS bucket, GCSFileIO** (`LAKE_FILE_IO=gcs`) |
| GCP identity | — | GKE: **Workload Identity** (KSAs `spark` — driver + executors — and `gdelt-ingest` → `gdelt-pipeline`, bucket-scoped), no keys of any kind; nodes run as `gdelt-nodes` |
| Catalog | Postgres container | Postgres StatefulSet + PVC |
| Spark | `docker compose run spark` (local[*]) | each application = a **Job whose pod is the client-mode driver** (`docker/spark/submit.sh`); `SPARK_EXECUTORS=N` starts N executor pods owned by the driver pod; RBAC service account `spark` |
| Checkpoints | named volume | k3d: PVC shared by driver/executors on one node; **GKE: `gs://…/checkpoints`** (Hadoop GCS connector), so a replacement driver on another node resumes |
| Ingestion | host venv / `ingest` service | `ingest-follow` Deployment (live tail), Jobs for backfill/replay |
| Serving, dashboard | containers | ClickHouse StatefulSet + PVC, Grafana Deployment; SQL, users and dashboard from ConfigMaps built from the same repo files |
| Monitoring | host script | `kafka-lag` Deployment; Spark progress listener → ClickHouse |

GKE sizing: one Standard zonal cluster (free management fee), 4 ×
`e2-standard-4` = 16 vCPU / 64 GB (≈ 13 GiB allocatable per node; the first
attempt with `e2-standard-2` failed — GKE reserves ≈ 25% of an 8 GB node, the
stateful services took ≈ 10 GiB, and a Gold driver + 2 executors could not be
scheduled; free-trial accounts capped at 8 vCPU use `e2-highmem-2`), 30 GB `pd-standard` boot
disks; persistent disks 3 × 30 GB (Kafka), 20 GB (ClickHouse), 2 GB (catalog).
Estimated ≈ 13 USD/day running 24/7; executors run 2 cores, 3g heap + 1g
off-heap (RocksDB state); `k8s/gke/pause.sh` scales the node pool
to 0 while keeping disks and buckets.

Why not operators (Strimzi, Spark Operator): each adds CRDs and a controller
to install, version and debug; plain StatefulSets/Jobs keep every moving part
visible in ~10 YAML files, and Spark's native Kubernetes scheduler already
provides executor pods, ownership and retries. Operators remain an option if
the deployment outgrows a course project.

Experiments run from `k8s/bin/exp-scaleout.sh` (1/2/4 executors over the
same backlog, suffixed tables) and `k8s/bin/exp-fault.sh` (kill executor,
driver, broker during a restartable run, then reconcile). Status: validated end
to end on k3d (2026-12-07) and then on GKE (9–12 December 2026), where the
eight-week dataset, the experiments and the live run were executed. Results
and evidence: [experiment_scenarios.md](experiment_scenarios.md) and
[cluster/](cluster/).

---

## 10. Known limitations

* Single Kafka broker / RF 1 on Compose and k3d — broker-failure experiments
  need the GKE overlay (3 brokers).
* LocalStack (Compose, k3d) keeps objects in memory: a restart empties the raw
  zone and the lake while Kafka and the catalog survive (dangling Iceberg
  pointers; recovery in guide 1). GKE uses GCS and is not affected.
* GKG entity extraction is noisy (e.g. concatenated names such as
  "llpjoseph e levi"), and syndicated press releases inflate single
  subjects; bursts are ranked by z on article share, not by distinct outlets.
* The burst job's trigger duration (~20 s) sits at its 20 s interval because
  each touched 24 h window is fully re-scored; a separate cadence per
  granularity is future work.
* Flink comparison (stretch goal) is a skeleton only.
