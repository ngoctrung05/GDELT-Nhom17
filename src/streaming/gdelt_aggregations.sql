-- Skeleton Flink SQL job for GDELT 2.0 event processing (W8 Spark-vs-Flink
-- comparison target; the production Gold job is window_aggregations.py).
-- Run via the Flink SQL client or submit programmatically.
--
-- Wire contract (src/common/gdelt_columns.py, envelope v2): the producer
-- NESTS the 61 GDELT fields under `raw`, all as strings:
--   {"envelope_version": 2, "ingest_date": "...", "source_file": "YYYYMMDDHHMMSS",
--    "raw": {"globaleventid": "...", "dateadded": "YYYYMMDDHHMMSS", ...}}
-- so the source DDL declares `raw` as a ROW (flat top-level columns would
-- read as NULL). Event time = raw.dateadded (UTC 15-min publication slot),
-- identical to common/pipeline.event_parts on the Spark side.

-- 1. Source: raw GDELT 2.0 envelopes from Kafka (subset of the 61 fields)
CREATE TABLE gdelt_events_raw (
    envelope_version INT,
    ingest_date STRING,
    source_file STRING,
    raw ROW<
        globaleventid STRING,
        sqldate STRING,
        actor1countrycode STRING,
        actor2countrycode STRING,
        actiongeo_countrycode STRING,
        eventcode STRING,
        eventrootcode STRING,
        goldsteinscale STRING,
        nummentions STRING,
        avgtone STRING,
        dateadded STRING
    >,
    -- Session time zone must be UTC (SET 'table.local-time-zone' = 'UTC').
    event_time AS TO_TIMESTAMP(raw.dateadded, 'yyyyMMddHHmmss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '48' HOUR
) WITH (
    'connector' = 'kafka',
    'topic' = 'gdelt-events-raw',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'gdelt-flink-consumer',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true',
    'scan.startup.mode' = 'earliest-offset'
);

-- 2. Sink: hourly country aggregates (placeholder — the Spark job owns the
--    real gdelt-aggregates-gold changelog; point this at gdelt-aggregates-demo
--    for side-by-side comparison runs)
CREATE TABLE gdelt_hourly_agg (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    actiongeo_countrycode STRING,
    event_count BIGINT,
    avg_tone DOUBLE,
    sum_mentions BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'gdelt-aggregates-demo',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

-- 3. Example aggregate query (to be refined in W8)
INSERT INTO gdelt_hourly_agg
SELECT
    window_start,
    window_end,
    COALESCE(raw.actiongeo_countrycode, 'UNK') AS actiongeo_countrycode,
    COUNT(*) AS event_count,
    AVG(CAST(raw.avgtone AS DOUBLE)) AS avg_tone,
    SUM(COALESCE(CAST(raw.nummentions AS BIGINT), 0)) AS sum_mentions
FROM TABLE(
    TUMBLE(TABLE gdelt_events_raw, DESCRIPTOR(event_time), INTERVAL '1' HOUR))
GROUP BY window_start, window_end, COALESCE(raw.actiongeo_countrycode, 'UNK');
