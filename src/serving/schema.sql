-- ClickHouse serving layer.
--
-- The authoritative DDL is applied automatically from
--   docker/clickhouse/init/01_gold_schema.sql  (Gold queue, country/category/
--       geo/topic ReplacingMergeTree tables, routing MVs)
--   docker/clickhouse/init/02_analytics.sql    (burst scores, rising_topics(),
--       geo_concentration, latency log/views, metrics tables)
-- or re-applied with scripts/apply_clickhouse_schema.sh [--reset].
-- Keep exactly one definition to avoid schema drift: this file only carries
-- objects beyond the auto-init set (debug mirror + example dashboard queries)
-- and is applied manually:
--   docker exec -i gdelt-clickhouse clickhouse-client --multiqueries < src/serving/schema.sql

-- Raw-events debug mirror (occasional spot-checks against Kafka samples;
-- NOT populated by default — load via a one-off spark-submit when needed).
CREATE TABLE IF NOT EXISTS gdelt.events_raw_mirror
(
    event_time           DateTime('UTC'),   -- GDELT 2.0 dateadded (15-min slot)
    globaleventid        UInt64,
    sqldate              UInt32,            -- day the event occurred
    actor1countrycode    Nullable(String),
    actor2countrycode    Nullable(String),
    actiongeo_countrycode Nullable(String),
    eventcode            Nullable(String),
    goldsteinscale       Nullable(Float64),
    nummentions          Nullable(UInt32),
    avgtone              Nullable(Float64),
    sourceurl            String
)
ENGINE = MergeTree
ORDER BY (event_time, globaleventid);

-- Example queries (the Grafana dashboard's full set lives in
-- docker/grafana/build_dashboard.py). Always FINAL / aggregate-max over
-- ReplacingMergeTree revisions rather than trusting raw counts.

-- The required function: subjects that rose most strongly in the latest
-- 1-hour window relative to their historical baseline:
--   SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20);

-- Geographical concentration per day:
--   SELECT window_start, effective_countries, top_country, top_share
--   FROM gdelt.geo_concentration WHERE granularity = '24h' ORDER BY window_start;

-- Batch-level end-to-end latency of the last live run:
--   SELECT record_type, quantile(0.5)(end_to_end_s), quantile(0.95)(end_to_end_s)
--   FROM gdelt.pipeline_latency_batches
--   WHERE inserted_at > now() - INTERVAL 1 HOUR GROUP BY record_type;

-- Country heat for the latest 1-hour window per country:
--   SELECT country, argMax(event_count, updated_at) AS n
--   FROM gdelt.gold_country_agg WHERE granularity = '1h'
--   GROUP BY country ORDER BY n DESC LIMIT 20;

-- Category mix per 15-minute window (event-category distribution):
--   SELECT window_start, eventrootcode, argMax(cameo_label, updated_at),
--          argMax(event_count, updated_at)
--   FROM gdelt.gold_category_agg WHERE granularity = '15m'
--   GROUP BY window_start, eventrootcode ORDER BY window_start DESC;

-- 24h top movers (raw input of the burst baseline):
--   SELECT window_start, country, argMax(event_count, updated_at) AS n
--   FROM gdelt.gold_country_agg WHERE granularity = '24h'
--   GROUP BY window_start, country ORDER BY window_start DESC LIMIT 50;
