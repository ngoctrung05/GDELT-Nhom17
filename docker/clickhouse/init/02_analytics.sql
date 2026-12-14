-- W6/W7 serving objects: burst scores, the rising-topics function,
-- geographical concentration, end-to-end latency log and pipeline metrics.
-- Applied after 01_gold_schema.sql (same lifecycle; see that file's NOTE).

-- ---------------------------------------------------------------- bursts --
CREATE TABLE IF NOT EXISTS gdelt.burst_queue
(
    granularity     String,
    window_start    DateTime64(3, 'UTC'),
    window_end      DateTime64(3, 'UTC'),
    subject_type    String,
    subject         String,
    observed        UInt64,
    window_total    UInt64,
    share           Float64,
    base_mean_share Nullable(Float64),
    base_std_share  Nullable(Float64),
    base_windows    UInt32,
    expected        Nullable(Float64),
    lift            Nullable(Float64),
    zscore          Nullable(Float64),
    is_burst        Bool,
    avg_tone        Nullable(Float64),
    updated_at      DateTime64(3, 'UTC'),
    max_ingest_ts   Nullable(DateTime64(3, 'UTC'))
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'gdelt-bursts',
    kafka_group_name = 'clickhouse-bursts',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS gdelt.burst_scores
(
    granularity     LowCardinality(String),
    window_start    DateTime64(3, 'UTC'),
    window_end      DateTime64(3, 'UTC'),
    subject_type    LowCardinality(String),
    subject         String,
    observed        UInt64,
    window_total    UInt64,
    share           Float64,
    base_mean_share Nullable(Float64),
    base_std_share  Nullable(Float64),
    base_windows    UInt32,
    expected        Nullable(Float64),
    lift            Nullable(Float64),
    zscore          Nullable(Float64),
    is_burst        Bool,
    avg_tone        Nullable(Float64),
    updated_at      DateTime64(3, 'UTC'),
    max_ingest_ts   Nullable(DateTime64(3, 'UTC'))
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (granularity, window_start, subject_type, subject);

CREATE MATERIALIZED VIEW IF NOT EXISTS gdelt.mv_burst_route
TO gdelt.burst_scores AS
SELECT * FROM gdelt.burst_queue;

-- The brief's required function, as a parameterized view:
--   SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20)
-- = subjects that rose most strongly in the latest window of that
-- granularity relative to their own historical baseline (z-score of the
-- volume-normalized share; see src/analytics/burst_detection.py).
CREATE VIEW IF NOT EXISTS gdelt.rising_topics AS
SELECT
    window_start, subject_type, subject, observed,
    round(expected, 1) AS expected, round(lift, 2) AS lift,
    round(zscore, 2) AS zscore, is_burst, base_windows
FROM gdelt.burst_scores FINAL
WHERE granularity = {granularity:String}
  AND window_start = (SELECT max(window_start) FROM gdelt.burst_scores
                      WHERE granularity = {granularity:String})
ORDER BY zscore DESC
LIMIT {n:UInt32};

-- ------------------------------------------------- geo concentration --
-- Per window: Herfindahl-Hirschman index over countries' share of located
-- events (1 = all news in one country), its inverse "effective number of
-- countries", and the top country with its share.
CREATE VIEW IF NOT EXISTS gdelt.geo_concentration AS
SELECT
    granularity, window_start,
    sum(distinct_events) AS events,
    count() AS countries,
    round(sum(distinct_events * distinct_events) / pow(sum(distinct_events), 2), 5) AS hhi,
    round(pow(sum(distinct_events), 2) / sum(distinct_events * distinct_events), 2)
        AS effective_countries,
    argMax(country, distinct_events) AS top_country,
    round(max(distinct_events) / sum(distinct_events), 4) AS top_share
FROM gdelt.gold_country_agg FINAL
WHERE country != 'UNK'
GROUP BY granularity, window_start;

-- -------------------------------------------------- end-to-end latency --
-- Append-only log of every aggregate revision's arrival. Decomposition:
--   max_ingest_ts  newest Kafka CreateTime among the window's inputs
--                  (producer/replay publish time)
--   updated_at     Spark micro-batch commit clock
--   inserted_at    ClickHouse arrival (Kafka engine flush)
CREATE TABLE IF NOT EXISTS gdelt.gold_latency_log
(
    record_type   LowCardinality(String),
    granularity   LowCardinality(String),
    window_start  DateTime64(3, 'UTC'),
    max_ingest_ts DateTime64(3, 'UTC'),
    updated_at    DateTime64(3, 'UTC'),
    inserted_at   DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (inserted_at, record_type)
TTL toDateTime(inserted_at) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS gdelt.mv_gold_latency
TO gdelt.gold_latency_log AS
SELECT record_type, granularity, window_start,
       assumeNotNull(max_ingest_ts) AS max_ingest_ts, updated_at,
       now64(3, 'UTC') AS inserted_at
FROM gdelt.gold_agg_queue
-- Changelog records written before max_ingest_ts existed (pre-W6) parse as
-- 1970-01-01, not NULL, when a consumer group is rewound — exclude them.
WHERE max_ingest_ts > toDateTime64('2001-01-01 00:00:00', 3, 'UTC');

CREATE MATERIALIZED VIEW IF NOT EXISTS gdelt.mv_burst_latency
TO gdelt.gold_latency_log AS
SELECT 'burst' AS record_type, granularity, window_start,
       assumeNotNull(max_ingest_ts) AS max_ingest_ts, updated_at,
       now64(3, 'UTC') AS inserted_at
FROM gdelt.burst_queue
WHERE max_ingest_ts > toDateTime64('2001-01-01 00:00:00', 3, 'UTC');

CREATE VIEW IF NOT EXISTS gdelt.pipeline_latency AS
SELECT
    inserted_at, record_type, granularity, window_start,
    dateDiff('millisecond', max_ingest_ts, updated_at) / 1000.0 AS ingest_to_spark_s,
    dateDiff('millisecond', updated_at, inserted_at) / 1000.0 AS spark_to_serving_s,
    dateDiff('millisecond', max_ingest_ts, inserted_at) / 1000.0 AS end_to_end_s
FROM gdelt.gold_latency_log;

-- Batch-level freshness (the number to report): one row per micro-batch
-- (record_type, updated_at), latency of its NEWEST input. The per-revision
-- view above overstates latency for re-scored rows whose own inputs are old
-- (a burst re-score rewrites every subject of a touched window, most with
-- no new input) — measured on the W7 live run: per-row burst p95 402 s vs
-- batch-level p95 39 s.
CREATE VIEW IF NOT EXISTS gdelt.pipeline_latency_batches AS
SELECT
    record_type, updated_at, last_insert AS inserted_at, revisions,
    dateDiff('millisecond', newest_input, updated_at) / 1000.0 AS ingest_to_spark_s,
    dateDiff('millisecond', updated_at, last_insert) / 1000.0 AS spark_to_serving_s,
    dateDiff('millisecond', newest_input, last_insert) / 1000.0 AS end_to_end_s
FROM (
    SELECT record_type, updated_at, max(inserted_at) AS last_insert,
           max(max_ingest_ts) AS newest_input, count() AS revisions
    FROM gdelt.gold_latency_log
    GROUP BY record_type, updated_at
);

-- ------------------------------------------------------------- metrics --
-- Written over HTTP by common/metrics.py (Spark StreamingQueryListener) and
-- src/monitoring/kafka_lag.py.
CREATE TABLE IF NOT EXISTS gdelt.stream_progress
(
    ts                     DateTime64(3, 'UTC'),
    query                  LowCardinality(String),
    batch_id               Int64,
    num_input_rows         UInt64,
    input_rows_per_sec     Float64,
    processed_rows_per_sec Float64,
    trigger_ms             UInt64,
    kafka_lag              Int64,
    state_rows             UInt64,
    state_memory_bytes     UInt64,
    executors              UInt32 DEFAULT 0
)
ENGINE = MergeTree
ORDER BY (query, ts)
TTL toDateTime(ts) + INTERVAL 60 DAY;

CREATE TABLE IF NOT EXISTS gdelt.kafka_offsets
(
    ts               DateTime64(3, 'UTC'),
    topic            LowCardinality(String),
    consumer_group   LowCardinality(String),
    end_offset       UInt64,
    committed_offset UInt64,
    lag              Int64
)
ENGINE = MergeTree
ORDER BY (topic, consumer_group, ts)
TTL toDateTime(ts) + INTERVAL 60 DAY;
