# 1. Running locally with Docker Compose

The whole pipeline on one laptop: Kafka, LocalStack (S3), Postgres (Iceberg
catalog), Spark jobs, ClickHouse and Grafana. Free; good for development and
for demos on a few days of data. It does **not** satisfy the course's
Kubernetes/cloud requirement — that is guide 3.

## 1.1 Requirements

| | Minimum | Measured on the dev laptop |
|---|---|---|
| OS | Linux, macOS or Windows + WSL2 | Ubuntu, kernel 7.0 |
| RAM | 12 GB (8 GB free for the stack + one Spark job) | 14 GB |
| Disk | 20 GB free per week of data | — |
| Software | Docker Engine 24+ with Compose v2, Python 3.10+, git, curl | Docker 28, Python 3.14 |

Check:

```bash
docker version --format '{{.Server.Version}}'
docker compose version
python3 --version
```

## 1.2 First start

```bash
git clone https://github.com/ngoctrung05/GDELT-Nhom17.git gdelt && cd gdelt

# Python environment for the host-side tools (producer, reports)
python3 -m venv .venv
.venv/bin/pip install -r src/ingestion/requirements.txt

# Start the services (first time pulls ~3 GB of images)
docker compose up -d
docker compose ps              # kafka, s3, lake-catalog, clickhouse, grafana: Up

# Kafka topics (auto-creation is disabled on purpose)
./scripts/create_topics.sh
```

Ports on the laptop: Kafka `localhost:9092`, S3 `localhost:4566`, ClickHouse
`localhost:8123`, Grafana `localhost:3000`.

## 1.3 Ingest data

Each UTC day = 96 fifteen-minute slots × 2 feeds (Events + GKG), about
0.5 GB zipped. Every file is archived to the S3 raw zone first, then published
to Kafka.

```bash
# one day (~5 min)
./scripts/run_ingestion.sh 2024-01-01

# several days in one go (keep ONE process, in date order — see note)
.venv/bin/python src/ingestion/gdelt_producer.py \
    --start-date 2024-01-01 --end-date 2024-01-07 --skip-existing

# a quick sample: first 2 hours of a day
GDELT_MAX_FILES=8 ./scripts/run_ingestion.sh 2024-01-01
```

* `--skip-existing` makes a backfill resumable: slots already in the raw zone
  are skipped instead of being published twice. If the command stops (network,
  Ctrl-C), run the same command again.
* Ingest days **in time order in a single process**: the streaming Gold job
  uses event-time watermarks, and interleaved weeks would arrive "late".

## 1.4 Process

```bash
./scripts/build_silver.sh            # Events -> lake.silver.gdelt_events
./scripts/build_gkg_silver.sh        # GKG    -> lake.silver.gdelt_gkg
./scripts/run_streaming.sh           # Gold: 4 aggregates x 15m/1h/24h windows
./scripts/run_bursts.sh --all --top 15   # burst scores + "rising topics" answer
```

The last command ends with tables such as:

```
=== Rising topics — 1h window starting 2024-01-07 23:00:00 UTC ===
type          subject             observed  expected    lift       z burst
person        a pendle hill             54       0.0   55.00   54.00   YES
```

## 1.5 Look at the results

* Dashboard: <http://localhost:3000> (anonymous viewer; admin login
  `admin` / `admin`). Set the time picker to the days you ingested
  (default 2024-01-01 → 2024-01-09).
* SQL on the serving layer:
  ```bash
  docker exec -it gdelt-clickhouse clickhouse-client
  SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20);
  ```
* SQL on the lake (Iceberg):
  ```bash
  ./scripts/lake_query.sh "SELECT count(*) FROM lake.silver.gdelt_gkg"
  ```
* Reports (Markdown in `docs/`):
  ```bash
  ./scripts/run_dq_report.sh             # data_quality_report.md
  ./scripts/run_analytics_report.sh      # analytics_report.md
  ./scripts/run_streaming_validation.sh  # streaming_report.md (~20 min)
  ```

Guide 4 explains every panel, table and report.

## 1.6 Live / simulated-live demo with latency

Ingest a day that is **not yet** in the pipeline at a fixed pace while the
streaming jobs run continuously; the script prints end-to-end latency:

```bash
./scripts/run_live_demo.sh 2024-01-08 20 48     # 48 slots, 20 s per slot (~16 min)
KEEP_RUNNING=1 ./scripts/run_live_demo.sh ...   # leave the jobs up for the dashboard
```

## 1.7 Stopping, restarting, cleaning up

```bash
docker compose stop        # stop, keep data
docker compose start       # resume
docker compose down        # remove containers, keep volumes
docker compose down -v     # remove EVERYTHING including data volumes
```

> **Important — LocalStack is not persistent.** The free LocalStack image
> keeps S3 objects in memory: after `docker compose down`/a reboot the raw
> zone and the Iceberg data files are gone, while Kafka and the Iceberg
> catalog (Postgres) survive. Iceberg tables then point at missing files.
> Recover with:
> ```bash
> ./scripts/reset_lake.sh                 # forget the dangling tables
> # re-ingest (the raw zone is empty, so nothing is skipped)
> .venv/bin/python src/ingestion/gdelt_producer.py --start-date 2024-01-01 --end-date 2024-01-07
> ./scripts/build_silver.sh --rebuild && ./scripts/build_gkg_silver.sh --rebuild
> ./scripts/run_streaming.sh --reset && ./scripts/run_bursts.sh --all --reset
> ```
> Kafka also deletes records older than 7 days. On GKE the raw zone and the
> lake live on Google Cloud Storage and survive everything.

## 1.8 Common problems

| Symptom | Cause / fix |
|---|---|
| `Connection refused localhost:9092` | Stack not running: `docker compose up -d` |
| Producer: `bucket 'gdelt-raw' not reachable` | LocalStack restarting; wait 20 s, or `docker compose restart s3` |
| Spark job: `NotFoundException ... metadata.json` | Iceberg pointers dangle after a LocalStack restart — see the box above |
| A job hangs after `[gold] done` | Fixed by `common.pipeline.shutdown()`; if it still happens, `docker ps` and `docker stop` the `spark-run` container |
| Grafana panels empty | Time picker outside the ingested dates, or ClickHouse not fed yet: `./scripts/apply_clickhouse_schema.sh --reset` |
| Laptop freezes | Too little RAM: stop Grafana (`docker compose stop grafana`) and run one Spark job at a time |
