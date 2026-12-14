-- Serving-layer schema for the Gold aggregates (applied automatically on
-- first ClickHouse start; re-apply on an existing volume with
-- scripts/apply_clickhouse_schema.sh [--reset]).
--
-- The streaming job publishes every aggregate revision to
-- gdelt-aggregates-gold; all record types (country, category, geo, topic)
-- share one topic, so the queue table carries the union of fields and the
-- routing MVs split them. ReplacingMergeTree(updated_at) collapses revisions
-- by the window key -> the final aggregate wins, mirroring the Iceberg MERGE
-- contract. Dashboards query with FINAL (or aggregate-max) for exactness.
--
-- Timestamps are DateTime64(3) fed by "yyyy-MM-dd HH:mm:ss.SSS" strings:
-- Spark 3.5 to_json emits ISO-8601 with a trailing 'Z', which 24.8's
-- JSONEachRow reader rejects mid-value (measured), so emit_to_kafka renders
-- timestamps without it.
--
-- NOTE: docker-entrypoint-initdb.d only runs on an EMPTY data volume, and a
-- Kafka-engine table cannot be ALTERed — schema changes go through
-- scripts/apply_clickhouse_schema.sh --reset (drops + recreates the database
-- and rewinds the consumer groups so the topics re-fill every table).

CREATE DATABASE IF NOT EXISTS gdelt;

CREATE TABLE IF NOT EXISTS gdelt.gold_agg_queue
(
    record_type        String,
    granularity        String,
    window_start       DateTime64(3, 'UTC'),
    window_end         DateTime64(3, 'UTC'),
    country            Nullable(String),
    eventrootcode      Nullable(String),
    cell_lat           Nullable(Float64),
    cell_lon           Nullable(Float64),
    topic_type         Nullable(String),
    topic              Nullable(String),
    event_count        Nullable(UInt64),
    doc_count          Nullable(UInt64),
    distinct_events    Nullable(UInt64),
    distinct_countries Nullable(UInt64),
    sum_mentions       Nullable(UInt64),
    avg_tone           Nullable(Float64),
    avg_goldstein      Nullable(Float64),
    cameo_label        Nullable(String),
    updated_at         DateTime64(3, 'UTC'),
    max_ingest_ts      Nullable(DateTime64(3, 'UTC'))
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'gdelt-aggregates-gold',
    kafka_group_name = 'clickhouse-gold',
    kafka_format = 'JSONEachRow',
    -- 24.x has no kafka_auto_offset_reset setting (a new group id starts
    -- from the earliest offset by default — verified: the queue drains the
    -- backlog on first attach; an unknown setting aborts the init script).
    kafka_num_consumers = 2,
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS gdelt.gold_country_agg
(
    granularity     LowCardinality(String),
    window_start    DateTime64(3, 'UTC'),
    window_end      DateTime64(3, 'UTC'),
    country         String,
    event_count     UInt64,
    distinct_events UInt64,
    avg_tone        Nullable(Float64),
    sum_mentions    UInt64,
    avg_goldstein   Nullable(Float64),
    updated_at      DateTime64(3, 'UTC'),
    max_ingest_ts   Nullable(DateTime64(3, 'UTC'))
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (granularity, country, window_start);

CREATE TABLE IF NOT EXISTS gdelt.gold_category_agg
(
    granularity        LowCardinality(String),
    window_start       DateTime64(3, 'UTC'),
    window_end         DateTime64(3, 'UTC'),
    eventrootcode      String,
    cameo_label        Nullable(String),
    event_count        UInt64,
    distinct_countries Nullable(UInt64),
    sum_mentions       UInt64,
    avg_tone           Nullable(Float64),
    updated_at         DateTime64(3, 'UTC'),
    max_ingest_ts      Nullable(DateTime64(3, 'UTC'))
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (granularity, eventrootcode, window_start);

-- 1x1 degree action-location grid (map panel / geographical concentration)
CREATE TABLE IF NOT EXISTS gdelt.gold_geo_agg
(
    granularity   LowCardinality(String),
    window_start  DateTime64(3, 'UTC'),
    window_end    DateTime64(3, 'UTC'),
    cell_lat      Float64,
    cell_lon      Float64,
    event_count   UInt64,
    sum_mentions  UInt64,
    avg_tone      Nullable(Float64),
    updated_at    DateTime64(3, 'UTC'),
    max_ingest_ts Nullable(DateTime64(3, 'UTC'))
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (granularity, window_start, cell_lat, cell_lon);

-- GKG themes / persons / organizations (+ topic_type='total' volume rows)
CREATE TABLE IF NOT EXISTS gdelt.gold_topic_agg
(
    granularity   LowCardinality(String),
    window_start  DateTime64(3, 'UTC'),
    window_end    DateTime64(3, 'UTC'),
    topic_type    LowCardinality(String),
    topic         String,
    doc_count     UInt64,
    avg_tone      Nullable(Float64),
    updated_at    DateTime64(3, 'UTC'),
    max_ingest_ts Nullable(DateTime64(3, 'UTC'))
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (granularity, topic_type, topic, window_start);

CREATE MATERIALIZED VIEW IF NOT EXISTS gdelt.mv_country_route
TO gdelt.gold_country_agg AS
SELECT
    granularity, window_start, window_end,
    coalesce(country, 'UNK') AS country,
    coalesce(event_count, 0) AS event_count,
    coalesce(distinct_events, event_count, 0) AS distinct_events,
    avg_tone, coalesce(sum_mentions, 0) AS sum_mentions, avg_goldstein,
    updated_at, max_ingest_ts
FROM gdelt.gold_agg_queue
WHERE record_type = 'country';

CREATE MATERIALIZED VIEW IF NOT EXISTS gdelt.mv_category_route
TO gdelt.gold_category_agg AS
SELECT
    granularity, window_start, window_end,
    coalesce(eventrootcode, 'UNK') AS eventrootcode,
    cameo_label,
    coalesce(event_count, 0) AS event_count,
    distinct_countries,
    coalesce(sum_mentions, 0) AS sum_mentions, avg_tone, updated_at, max_ingest_ts
FROM gdelt.gold_agg_queue
WHERE record_type = 'category';

CREATE MATERIALIZED VIEW IF NOT EXISTS gdelt.mv_geo_route
TO gdelt.gold_geo_agg AS
SELECT
    granularity, window_start, window_end,
    assumeNotNull(cell_lat) AS cell_lat, assumeNotNull(cell_lon) AS cell_lon,
    coalesce(event_count, 0) AS event_count,
    coalesce(sum_mentions, 0) AS sum_mentions, avg_tone, updated_at, max_ingest_ts
FROM gdelt.gold_agg_queue
WHERE record_type = 'geo' AND cell_lat IS NOT NULL AND cell_lon IS NOT NULL;

CREATE MATERIALIZED VIEW IF NOT EXISTS gdelt.mv_topic_route
TO gdelt.gold_topic_agg AS
SELECT
    granularity, window_start, window_end,
    coalesce(topic_type, 'UNK') AS topic_type, coalesce(topic, '') AS topic,
    coalesce(doc_count, 0) AS doc_count, avg_tone, updated_at, max_ingest_ts
FROM gdelt.gold_agg_queue
WHERE record_type = 'topic';
