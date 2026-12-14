# Experiment scenarios — Global News Event Stream Analytics with GDELT

**English** | [Tiếng Việt](experiment_scenarios.vi.md)

Every test scenario of the system: goal, how to run it, metrics, pass criteria
and status. The scenarios follow the brief's *System Experiments*
(`docs/project_brief.md`): **throughput, window size, scale-out, failure**, plus
correctness checks and a live run.

**Environment:** GKE, 4 × e2-standard-4 (16 vCPU, 64 GB); Kafka 3 brokers
(KRaft, RF 3, min ISR 2); Spark 3.5 Structured Streaming (driver in the Job pod,
executors 2 cores / 3 GB heap + 2 GB off-heap); Iceberg on GCS; ClickHouse;
Grafana. **Data:** GDELT 2.0, 2024-01-01 → 2024-02-25 (8 weeks): 7,140,847
events, 7,855,564 GKG articles, 32.27 GB raw zone.

**Safety convention:** experiments write to suffixed tables (`_scaleN`,
`_fault`) and the `gdelt-aggregates-demo` topic, so canonical tables and the
dashboard are untouched. Results land in
`docs/cluster/experiments/<kind>-<time>/`.

## Summary

| ID | Scenario | Brief requirement | Status | Key result |
|---|---|---|---|---|
| C1 | Gold ↔ Silver reconciliation (Events) | Correctness | ✅ Done | 7,140,847 = 7,140,847 (9 Dec); after replay + live 7,815,135 = 7,815,135 (12 Dec) at 15m/1h/24h; top-5 countries EXACT |
| C2 | Topic & geo ↔ Silver reconciliation | Correctness | ✅ Done | 12 Dec: 8,543,365 articles, theme 203,148,053, person 27,997,479, org 20,451,964 — OK; geo 7,599,394 — OK |
| C3 | Independent burst-score recomputation | Correctness | ✅ Done | Spark = Python at all 3 granularities |
| C4 | Idempotent re-ingestion / re-processing | Processing semantics | ✅ Done | Silver: 7,212 re-ingested records → `already_present`, 0 duplicates; GKG: 695 re-emits dropped |
| S1 | Scale-out 1 → 2 → 4 executors | Scale-out | ✅ Done | 68 → 38 → 27 min; speedup 1.8× / 2.56× |
| T1 | Micro-batch size | Throughput | ✅ Done | best at 500k/batch: 4,162 events/s (100k: 2,653; 2M: 3,722) |
| T2 | Paced replay + latency ("emerging event" demo) | Throughput, demo deliverable | ✅ Done, recorded | 192/192 slots at 45×; E2E p50 55–121 s, p95 70–204 s before the memory incident |
| W1 | Window-size trade-off 15m / 1h / 24h | Window size | ✅ Done | 3–30× less state/rows for longer windows; newest-window scoring ≈ 2 min for all 3 |
| W2 | Watermark and late data | Stretch goal | ✅ Done (Compose) | `docs/streaming_report.md` |
| F1 | Executor kill | Failure | ✅ Done (×2) | executor replaced, job completed |
| F2 | Driver kill (checkpoint recovery) | Failure | ✅ Done (×2) | recovery 155–159 s; 1 batch replayed; reconciliation EXACT |
| F3 | Kafka broker kill | Failure | ✅ Done (×2) | no job failure, no data loss |
| F4 | Serving-layer outage (ClickHouse) | Failure | ✅ Done, recorded | queries back after 28 s; 566,867 rows before = after |
| L1 | Live run on real GDELT | Throughput/latency | ✅ Done (2 h) | E2E p50 67–134 s, p95 73–193 s; max lag 0 |

---

## 1. Correctness (C)

### C1 — Gold ↔ Silver reconciliation (Events)

- **Goal:** show the streaming pipeline neither loses nor duplicates events.
- **Hypothesis:** per granularity, Σ `event_count` over Gold windows = Silver
  event count; top countries and the CAMEO distribution equal batch GROUP BYs
  over Silver.
- **Run:** `k8s/bin/reports.sh gold` (`src/streaming/validate_gold.py`).
- **Pass:** every row `OK`, `EXACT`, `MATCHES`.
- **Result:** pass — [`gold_validation.md`](cluster/gold_validation.md): 7,815,135 =
  7,815,135 after the replay, two executor OOMs, F4 and L1.
- **Note:** the report generated right after L1 said MISMATCH because slot 07:45 UTC arrived
  while Gold was shutting down: Silver had it, Gold did not. The gap was exactly that slot
  (634 events, 570 articles). Once restarted, Gold resumed from its checkpoint and the
  reconciliation matched, with nothing re-ingested.

### C2 — Topic & geo reconciliation

- **Goal:** check the topic query (GKG explode + within-watermark dedup) and
  the geo-cell query.
- **Run:** `k8s/bin/reports.sh analytics` (`src/analytics/validate_w6.py`).
- **Pass:** article totals, theme/person/organization assignment totals and
  located-event totals equal Silver at all 3 granularities.
- **Result:** pass — [`analytics_report.md`](cluster/analytics_report.md). The
  first run was off by 693 themes: Silver kept the *latest* and Gold the
  *first* copy when GDELT re-emitted a `gkgrecordid`; with one "first copy
  wins" rule everywhere the match is exact.

### C3 — Burst-score recomputation

- **Goal:** verify the Spark RANGE-frame z-score implementation.
- **Run:** part of `reports.sh analytics`: the top-z row per granularity is
  recomputed (baseline, z) in plain Python.
- **Pass:** base windows, baseline share and z agree (rounding).
- **Result:** pass (e.g. 1h: `carl weathers`, z = 271.985 in both).

### C4 — Idempotency

- **Goal:** re-ingestion or re-processing creates no duplicate records.
- **Evidence:** the Silver build after the backfill reported
  `already_present=7212` (sample slots ingested earlier), the data-quality
  report shows `Duplicate key rows = 0`; GKG Silver dropped 695 re-emitted
  articles (7,855,564 new). Gold `MERGE`s on the window key → a re-run batch
  rewrites the same values.

## 2. Scale-out (S)

### S1 — Same workload, 1 / 2 / 4 executors

- **Goal:** measure horizontal scalability of Spark Structured Streaming.
- **Setup:** the full Kafka backlog (7,140,847 events), the 3 Events queries
  (country, category, geo), `maxOffsetsPerTrigger=500000`, fresh checkpoints
  per run, tables `_scale1/2/4`.
- **Run:**
  ```bash
  nohup bash -c 'ONLY=country,category,geo k8s/bin/exp-scaleout.sh; k8s/gke/pause.sh' > ~/scaleout.log 2>&1 &
  ```
- **Metrics:** wall time, processing time (sum of micro-batch durations),
  speedup, events/s.
- **Result:** [`results.md`](cluster/experiments/scaleout-20261209-1551/results.md)

  | Executors | Processing (s) | Speedup | Events/s | Efficiency |
  |---|---|---|---|---|
  | 1 | 4098 | 1.0× | 1,742 | 100 % |
  | 2 | 2270 | 1.8× | 3,145 | 90 % |
  | 4 | 1601 | 2.56× | 4,460 | 64 % |

- **Analysis:** near-linear from 1 to 2; diminishing at 4 because (1)
  `gdelt-events-raw` has 3 partitions, capping source-read parallelism at 3
  tasks; (2) fixed per-micro-batch cost (driver planning, checkpoint writes to
  GCS, Iceberg MERGE commit) does not parallelize — Amdahl's law; (3) executors
  share nodes with Kafka/ClickHouse/catalog.
- **Out of scope:** the topic (GKG) query, which takes hours per run with 1
  executor; stated in the report.

## 3. Throughput (T)

### T1 — Micro-batch size

- **Goal:** trade-off between batch size, throughput and per-batch latency.
- **Hypothesis:** larger batches → higher throughput (fixed cost amortized)
  but longer batches (higher latency).
- **Run** (2 executors, 2 Events queries for speed; ≈ 1–1.5 h total):
  ```bash
  nohup bash -c 'for cap in 100000 500000 2000000; do
      EXECUTORS_LIST="2" ONLY=country,category MAX_PER_TRIGGER=$cap k8s/bin/exp-scaleout.sh
    done; k8s/gke/pause.sh' > ~/batchsize.log 2>&1 &
  ```
- **Metrics:** events/s, batch count, trigger p50/p95 (`gdelt.stream_progress`,
  query `gdelt-gold-country_scale2`).
- **Pass:** three data points with an explained trend.
- **Result** (`scaleout-20261210-0115`, `-0202`, `-0233`; 7,140,847 events, 2 executors):

  | Batch | Batches | Processing (s) | Events/s | Trigger p50 (s) | Trigger p95 (s) |
  |---|---|---|---|---|---|
  | 100,000 | 73 | 2692 | 2,653 | 36.8 | 49.9 |
  | 500,000 | 16 | 1716 | **4,162** | 115.7 | 147.2 |
  | 2,000,000 | 5 | 1919 | 3,722 | 516.2 | 559.3 |

- **Analysis:** 100k → 500k raises throughput 57 % as the fixed per-batch cost
  (GCS checkpoint, Iceberg commit, planning) is spread over more events; 2M
  *lowers* it 11 % (memory/GC pressure and large shuffles on 2 executors) while
  each batch takes almost 9 min — ≈ 4.5× the latency. 500k (the pipeline
  default) is the sweet spot.

### T2 — Paced replay + end-to-end latency ("emerging event" demo)

- **Goal:** the brief's deliverable — *an emerging event becomes visible on the
  dashboard during replay*; measure Kafka lag, rows/s and end-to-end latency
  under continuous input.
- **Precondition:** run **before L1** (live 2026 data pushes the watermark past
  2024 and every later 2024 record is dropped as late). The replayed days must
  **not** be in the pipeline yet: 2024-02-26 → 2024-02-27.
- **Run** (≈ 1 h for 2 days of news):
  ```bash
  k8s/bin/pipeline.sh live-start --no-follow        # continuous Gold + bursts
  k8s/bin/ingest-job.sh -d -n demo --start-date 2024-02-26 --end-date 2024-02-27 \
      --slot-seconds 20 --skip-existing             # one 15-min slot per 20 s = 45×
  k8s/bin/port-forward.sh                           # Grafana: 2024-02-25 → 2024-02-28, refresh 30 s
  # when the demo job is done:
  k8s/bin/pipeline.sh live-stop
  k8s/bin/reports.sh analytics
  ```
- **Metrics:** E2E latency p50/p95 per aggregate (Kafka publish → in
  ClickHouse), split publish→Spark commit and commit→ClickHouse; max Kafka lag;
  rows/s; screenshots of the *Rising topics* table changing over time.
- **Pass:** lag does not grow without bound (the pipeline keeps up with 45×);
  E2E latency of tens of seconds to a few minutes; at least one burst appears on
  the dashboard during the replay; `reports.sh` still reconciles OK afterwards.
- **Result** (2026-12-12, 03:32–04:36 UTC;
  [`replay-20261212-1032`](cluster/experiments/replay-20261212-1032/)): 192/192 files per
  feed, 308,486 events + 335,974 articles (80 + 88 records/s into Kafka). Every aggregate
  reached window 2024-02-27 23:45 at 04:49 UTC, about 13 min after the replay ended.

  | E2E latency (s) | Before the memory incident: p50 / p95 | Whole run: p50 / p95 |
  |---|---|---|
  | category | 55.0 / 70.2 | 65.3 / 390.0 |
  | country | 61.4 / 78.2 | 67.4 / 435.5 |
  | geo | 61.4 / 87.1 | 71.5 / 442.7 |
  | topic | 89.7 / 114.3 | 104.3 / 1085.5 |
  | burst | 121.1 / 203.5 | 186.6 / 880.9 |

- **Incident:** executors were OOMKilled twice (03:50 and 04:27 UTC) in 5 GiB pods: without
  room for page cache RocksDB kept re-reading from disk. Spark recovered from its
  checkpoints; with 6 GiB pods (`GOLD_EXECUTOR_MEMORY_OVERHEAD=3g`) it did not recur during
  the rest of the replay or L1. "Whole run" includes both incidents, the restarts and F4.
- **Demo:** the video shows a real emerging event: `mahmoud abbas`, `palestinian authority`,
  `mohammed shtayyeh` (lift 12–14) on the day the Palestinian prime minister resigned,
  2024-02-26.

## 4. Window size (W)

### W1 — 15m / 1h / 24h trade-off

- **Goal:** quantify the detection-latency / resource / sensitivity trade-off
  between window sizes.
- **Already measured** (from the reports):

  | | 15m | 1h | 24h |
  |---|---|---|---|
  | Country windows (Gold) | 380,683 | 168,197 | 12,483 |
  | Topic rows (ClickHouse) | 40.4 M | 27.6 M | 12.9 M |
  | Burst-scored rows | 8.85 M | 5.34 M | 2.55 M |
  | Bursts | 630,839 | 343,116 | 80,477 |
  | Minimum detection delay (window must close) | 15 min | 1 h | 24 h |

- **Measured:** time to score the newest window of each granularity — the
  per-update cost during a live run (Job wall time incl. ≈ 30–40 s Spark
  start-up): **15m 114 s, 1h 115 s, 24h 127 s**. Nearly flat: start-up and
  reading the Gold tables dominate, the per-window baseline is cheap; 24h is a
  bit higher because each window holds more subjects (~19k). Commands used:
  ```bash
  for g in 15m 1h 24h; do
    k8s/bin/spark-job.sh -n burst-$g analytics/burst_detection.py --latest --granularities $g
    kubectl -n gdelt get job burst-$g -o jsonpath='{.status.startTime} {.status.completionTime}{"\n"}'
  done
  ```
  Plus, during T2/L1, the trigger duration of the `--follow` burst job
  (re-scoring touched 24h windows dominates).
- **Discussion:** short windows detect sooner but are noisier (more bursts,
  shorter baselines) and cost more state/rows; long windows are stabler but late.

### W2 — Watermark and late data (done on Compose)

- 48-hour watermark (default) vs 15 minutes on a one-shot replay: 0.0 % dropped,
  because `availableNow` does not advance the watermark between batches;
  watermark loss only occurs under continuous triggers. Details:
  `docs/streaming_report.md`.

## 5. Failure and recovery (F)

Expected semantics: Kafka source + Spark checkpoints give **at-least-once**
(the in-flight batch is re-run with the same offsets); idempotent sinks
(`MERGE` on the window key, `ReplacingMergeTree`) make the stored results
**effectively exactly-once**.

### F1, F2, F3 — Kill an executor, the driver, a broker (one run)

- **Setup:** Gold job (country + category) with 2 executors,
  `maxOffsetsPerTrigger=50000` (many small batches so it lasts minutes),
  tables `_fault`, Job `backoffLimit=3`.
- **Attack:** after 60 s kill one executor pod (F1); after 90 s kill the driver
  pod (F2) — the Job starts a new driver that restores from the checkpoint on
  GCS; with `KILL_BROKER=1` kill broker `kafka-1` (F3) — partitions fail over
  to in-sync replicas.
- **Run** (the job re-aggregates all 7.1 M events; with 200,000 per batch ≈ 36
  batches, ≈ 35–45 min each; run twice to report a range):
  ```bash
  KILL_BROKER=1 MAX_PER_TRIGGER=200000 k8s/bin/exp-fault.sh
  ```
  The default 50,000 makes ≈ 143 batches (≈ 1 h+) because of the fixed per-batch cost.
- **Metrics:** recovery time (driver kill → first batch committed by the new
  driver); the `[gold:resume] … replay=N` line (re-run batch); batches around
  the kill (`gdelt.stream_progress`); post-fault reconciliation.
- **Pass:** the job completes; replay evidence (at-least-once); `_fault` ↔
  Silver still OK/EXACT (no loss, no duplicates); the broker kill does not fail
  the job (min ISR 2 still met).
- **Result** (`fault-20261209-2349`, `fault-20261210-0032`):

  | Run | Driver kill → first committed batch | Checkpoint seen by new driver | Reconciliation |
  |---|---|---|---|
  | 1 | 158.8 s | `last_planned=3 last_committed=2 replay=3` | 7,140,847 — OK, EXACT, MATCHES |
  | 2 | 155.2 s | `last_planned=2 last_committed=1 replay=2` | 7,140,847 — OK, EXACT, MATCHES |

  Run-1 breakdown (driver-2 log): new pod + JVM ≈ 15 s → executors registered
  ≈ 13 s → checkpoint restore and re-run of batch 3 (600k rows after the
  3-granularity expansion) 107 s, while broker `kafka-1` was being killed.
  Regular batches take 57–94 s, so most of the "recovery time" is re-running
  the interrupted batch — smaller batches recover faster (trade-off with T1).
- **Observed semantics:** at-least-once processing (batch 3 was planned but not
  committed → re-run with the same offsets), exactly-once *results* at rest
  (idempotent MERGE → reconciliation still exact). The broker loss did not fail
  the job: RF 3, min ISR 2 still satisfied.

### F4 — Serving-layer outage (ClickHouse)

- **Goal:** losing and recovering the serving layer loses no aggregates.
- **Run** (while T2 or L1 is running):
  ```bash
  k8s/bin/ch.sh "SELECT count() FROM gdelt.gold_country_agg FINAL"
  kubectl -n gdelt delete pod clickhouse-0
  kubectl -n gdelt get pod clickhouse-0 -w           # wait for Running
  k8s/bin/ch.sh "SELECT count() FROM gdelt.gold_country_agg FINAL"
  ```
- **Metrics:** serving downtime; `clickhouse-gold` consumer lag rising then
  back to 0 (`gdelt.kafka_offsets`); Grafana empty, then populated again.
- **Pass:** after recovery the row counts equal Iceberg Gold
  (`reports.sh analytics`, *Serving layer* table): the Kafka engine resumes from
  its committed offsets.
- **Result** (2026-12-12, pod deleted at 03:52:10 UTC during T2): new pod Ready after
  **23 s**, queries answered after **28 s**; `gold_country_agg` rows 566,867 before =
  566,867 after, 568,320 two minutes later (new data flowing again).
- **Limit of this measurement:** Gold had just lost an executor, so almost nothing was
  written to Kafka while ClickHouse was down. The run shows that the data survives and
  consumption resumes; it does not measure catching up on a large backlog.

## 6. Live (L)

### L1 — Real-time GDELT

- **Precondition:** run **last** — after T2 and every experiment on 2024 data.
- **Run** (1–2 h or more):
  ```bash
  k8s/bin/pipeline.sh live-start --no-follow
  nohup k8s/bin/exp-live.sh --minutes 120 > docs/cluster/.l1.log 2>&1 &
  # loads the last 3 days as baseline → follower → measure → stop → reports → pause
  # Grafana: Last 24 hours, granularity 15m/1h
  ```
- **Metrics:** E2E latency (GDELT slot published → in ClickHouse), Kafka lag,
  trigger durations.
- **Note:** burst baselines need at least 16 × 15m, 12 × 1h and 3 × 24h windows with data,
  so `exp-live.sh` loads the most recent days before measuring.
- **Result** (2026-12-12, 05:34–07:35 UTC;
  [`live-20261212-1234`](cluster/experiments/live-20261212-1234/)), Kafka publish → in
  ClickHouse:

  | Type | Batches | p50 (s) | p95 (s) | Max (s) |
  |---|---|---|---|---|
  | category | 6 | 67.2 | 79.7 | 81.6 |
  | country | 6 | 68.3 | 72.9 | 73.0 |
  | geo | 6 | 72.7 | 78.4 | 78.4 |
  | topic | 7 | 78.2 | 107.9 | 116.5 |
  | burst | 36 | 133.7 | 192.9 | 204.6 |

- **Analysis:** GDELT publishes every 15 minutes and each file is fully processed in 1–2
  minutes with a maximum Kafka lag of 0, so the pipeline keeps up. For Gold most of the time
  (59–70 s) is the Iceberg MERGE plus checkpoint writes to GCS. The Gold sample is small (6–7
  batches): treat p95 as indicative.
- **Bug found:** the history loader requested slots that were not published yet; GDELT's CDN
  caches the 404 for an hour, so the follower missed slots 05:30–06:00 UTC. The script no
  longer requests future slots, and the next `exp-live.sh` run backfills the missing ones.

---

## Suggested order

| Day | Scenarios | Time |
|---|---|---|
| Wednesday night | F1–F3 (×2), T1, W1 (unattended) — ✅ done | ≈ 3.5 h |
| Saturday 12 Dec | T2 + F4 during the replay (screen recording), L1, final `reports.sh` — ✅ done | ≈ 4.5 h |

Run `k8s/gke/pause.sh` after every session (≈ 0.54 USD/h while running).
