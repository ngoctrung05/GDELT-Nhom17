#!/usr/bin/env python3
"""
GDELT Gold streaming aggregations: Kafka (gdelt-events-raw + gdelt-gkg-raw)
-> windowed aggregates -> Iceberg (lake.gold.*) + Kafka (gdelt-aggregates-gold).

Engine: Spark Structured Streaming (Flink SQL skeleton in
gdelt_aggregations.sql stays the W8 comparison target).

Aggregates (one streaming query each, own checkpoint), all at 15-minute,
1-hour and 24-hour tumbling event-time windows:
  * country   — Events per action country (count, exact distinct, tone,
                mentions, Goldstein)                       [W5]
  * category  — CAMEO root-category distribution            [W5]
  * geo       — Events per 1°x1° action-location grid cell (map view /
                geographical concentration)                 [W6]
  * topic     — GKG articles per theme / person / organization, plus one
                `total` row per window (normalizer for burst detection)
                                                            [W6]

Correctness contract:
  * event time: Events = `dateadded`, GKG = `date` — both the UTC 15-min
    publication slot, from common/pipeline (EventParts / GkgParts), the
    SAME implementations Silver uses, so Gold<->Silver reconciles exactly.
  * Watermark default "48 hours" (backlog replay lossless; see
    docs/streaming_report.md for what shorter watermarks cost).
  * GKG articles are de-duplicated on `gkgrecordid` before the explode
    (dropDuplicatesWithinWatermark in streaming, dropDuplicates in
    backfill), so replaying a slot never inflates topic counts — which would
    otherwise fabricate bursts. Events keep `event_count` (raw rows) next to
    the exact `distinct_events`.
  * Sinks are idempotent: foreachBatch MERGE INTO on the window key, and the
    Kafka Gold topic carries the same upserts keyed by
    "<type>|<key cols>" for ClickHouse ReplacingMergeTree.
  * `max_ingest_ts` = newest Kafka CreateTime among the window's inputs and
    `updated_at` = the micro-batch's commit clock; ClickHouse stamps arrival
    (`inserted_at`), giving per-revision end-to-end latency
    (ingest -> Spark -> serving) without any extra instrumentation.
  * `availableNow` advances the watermark at exhaustion, so a one-shot run
    materializes every window including the tail; in continuous mode
    `--backfill` (batch Kafka read, no watermark, same sinks) finalizes the
    open tail and doubles as an independent stream==batch cross-check.

Semantics: at-least-once Kafka source + deterministic aggregates + upsert
sinks == effectively exactly-once results at rest. State store: RocksDB
(SPARK_STATE_STORE, default rocksdb) — the topic query holds ~10^6 groups.
Checkpoints on the named volume `spark-checkpoints` survive container exits.

Modes: --once (default, availableNow) | --stream --interval N | --backfill.
`--only country,topic` restricts which aggregates run.
"""

import argparse
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.metrics import make_progress_listener  # noqa: E402
from common.pipeline import (  # noqa: E402
    build_spark, ddl, ensure_columns, env, event_parts, gkg_envelope,
    checkpoint_state, gkg_parts, raw_batch, raw_frame, remove_path, shutdown,
)
from silver.validators import CAMEO_ROOTS  # noqa: E402

GRANULARITIES = [("15m", "15 minutes"), ("1h", "1 hour"), ("24h", "24 hours")]

# New columns are appended LAST (ensure_columns adds them to old tables and
# MERGE binds by position).
COUNTRY_GOLD_SCHEMA = [
    ("granularity", "STRING"), ("window_start", "TIMESTAMP"),
    ("window_end", "TIMESTAMP"), ("country", "STRING"),
    ("event_count", "BIGINT"), ("distinct_events", "BIGINT"),
    ("avg_tone", "DOUBLE"), ("sum_mentions", "BIGINT"),
    ("avg_goldstein", "DOUBLE"), ("updated_at", "TIMESTAMP"),
    ("max_ingest_ts", "TIMESTAMP"),
]
CATEGORY_GOLD_SCHEMA = [
    ("granularity", "STRING"), ("window_start", "TIMESTAMP"),
    ("window_end", "TIMESTAMP"), ("eventrootcode", "STRING"),
    ("cameo_label", "STRING"), ("event_count", "BIGINT"),
    ("distinct_countries", "BIGINT"), ("sum_mentions", "BIGINT"),
    ("avg_tone", "DOUBLE"), ("updated_at", "TIMESTAMP"),
    ("max_ingest_ts", "TIMESTAMP"),
]
GEO_GOLD_SCHEMA = [
    ("granularity", "STRING"), ("window_start", "TIMESTAMP"),
    ("window_end", "TIMESTAMP"), ("cell_lat", "DOUBLE"), ("cell_lon", "DOUBLE"),
    ("event_count", "BIGINT"), ("sum_mentions", "BIGINT"),
    ("avg_tone", "DOUBLE"), ("updated_at", "TIMESTAMP"),
    ("max_ingest_ts", "TIMESTAMP"),
]
TOPIC_GOLD_SCHEMA = [
    ("granularity", "STRING"), ("window_start", "TIMESTAMP"),
    ("window_end", "TIMESTAMP"), ("topic_type", "STRING"), ("topic", "STRING"),
    ("doc_count", "BIGINT"), ("avg_tone", "DOUBLE"),
    ("updated_at", "TIMESTAMP"), ("max_ingest_ts", "TIMESTAMP"),
]
GEO_CELL_DEGREES = 1.0


# ---------------------------------------------------------------- sources --
def events_frame(parsed, watermark):
    """Events envelopes -> event-time-tagged fact rows.

    ``watermark=None`` (backfill path) skips withWatermark: batch aggregation
    has no late-data concept, every row is counted exactly.
    """
    raw = F.col("e.raw")
    events = (
        parsed.filter(raw.isNotNull())
        .select(
            raw["globaleventid"].cast("bigint").alias("globaleventid"),
            event_parts(raw).event_time.alias("event_time"),
            F.coalesce(raw["actiongeo_countrycode"], F.lit("UNK")).alias("country"),
            F.coalesce(raw["eventrootcode"], F.lit("UNK")).alias("eventrootcode"),
            F.coalesce(raw["nummentions"].cast("int"), F.lit(0)).alias("nummentions"),
            raw["avgtone"].cast("double").alias("avgtone"),
            raw["goldsteinscale"].cast("double").alias("goldsteinscale"),
            raw["actiongeo_lat"].cast("double").alias("lat"),
            raw["actiongeo_long"].cast("double").alias("lon"),
            F.col("kafka_timestamp").alias("ingest_ts"),
        )
        .filter(F.col("event_time").isNotNull())
    )
    if watermark:
        events = events.withWatermark("event_time", watermark)
    return events


def gkg_frame(parsed, watermark):
    """GKG envelopes -> one row per (article, topic), articles de-duplicated."""
    raw = F.col("e.raw")
    g = gkg_parts(raw)
    docs = (
        parsed.filter(raw.isNotNull())
        .select(
            raw["gkgrecordid"].alias("gkgrecordid"),
            g.pub_time.alias("event_time"),
            g.tone.alias("tone"),
            g.themes.alias("themes"), g.persons.alias("persons"),
            g.organizations.alias("organizations"),
            F.col("kafka_timestamp").alias("ingest_ts"),
        )
        .filter(F.col("event_time").isNotNull() & F.col("gkgrecordid").isNotNull())
    )
    if watermark:
        docs = (docs.withWatermark("event_time", watermark)
                .dropDuplicatesWithinWatermark(["gkgrecordid"]))
    else:
        docs = docs.dropDuplicates(["gkgrecordid"])

    def tagged(arr, kind):
        return F.transform(arr, lambda t: F.struct(F.lit(kind).alias("topic_type"),
                                                   t.alias("topic")))

    topics = F.concat(
        tagged(F.col("themes"), "theme"),
        tagged(F.col("persons"), "person"),
        tagged(F.col("organizations"), "organization"),
        # One `total` row per article: per-window article count, the
        # normalizer burst detection divides by.
        F.array(F.struct(F.lit("total").alias("topic_type"), F.lit("*").alias("topic"))),
    )
    return (docs.select("event_time", "tone", "ingest_ts",
                        F.explode(topics).alias("t"))
            .select("event_time", "tone", "ingest_ts",
                    F.col("t.topic_type").alias("topic_type"),
                    F.col("t.topic").alias("topic")))


def with_granularities(df):
    """Expand each fact row to one row per window granularity (tumbling
    multi-window needs an explicit expansion: grouping on two window
    columns at once would aggregate only at the finest granularity)."""
    keep = [c for c in df.columns if c != "event_time"]
    parts = [
        df.withColumn("granularity", F.lit(label))
          .withColumn("window", F.window("event_time", dur))
          .select("granularity", F.col("window.start").alias("window_start"),
                  F.col("window.end").alias("window_end"), *keep)
        for label, dur in GRANULARITIES
    ]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def _cameo_map_expr():
    return F.create_map(*[x for kv in sorted(CAMEO_ROOTS.items())
                          for x in (F.lit(kv[0]), F.lit(kv[1]))])


# ----------------------------------------------------------- aggregations --
def country_counts(events):
    return (
        with_granularities(events)
        .groupBy("granularity", "window_start", "window_end", "country")
        .agg(F.count(F.lit(1)).alias("event_count"),
             # EXACT distinct: count_distinct() is unsupported on streaming
             # aggregations; size(collect_set()) is a supported object
             # aggregate (reconciliation tolerance 0).
             F.size(F.collect_set("globaleventid")).alias("distinct_events"),
             F.round(F.avg("avgtone"), 4).alias("avg_tone"),
             F.sum("nummentions").alias("sum_mentions"),
             F.round(F.avg("goldsteinscale"), 4).alias("avg_goldstein"),
             F.max("ingest_ts").alias("max_ingest_ts"))
    )


def category_counts(events):
    return (
        with_granularities(events)
        .groupBy("granularity", "window_start", "window_end", "eventrootcode")
        .agg(F.count(F.lit(1)).alias("event_count"),
             F.size(F.collect_set("country")).alias("distinct_countries"),
             F.sum("nummentions").alias("sum_mentions"),
             F.round(F.avg("avgtone"), 4).alias("avg_tone"),
             F.max("ingest_ts").alias("max_ingest_ts"))
        .withColumn("cameo_label", _cameo_map_expr()[F.col("eventrootcode")])
    )


def geo_cells(events):
    d = F.lit(GEO_CELL_DEGREES)
    located = (events
               .filter(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180)
                       # (0,0) is GDELT's "no coordinates" artefact, not a place
                       & ~((F.col("lat") == 0) & (F.col("lon") == 0)))
               .withColumn("cell_lat", F.floor(F.col("lat") / d) * d + d / 2)
               .withColumn("cell_lon", F.floor(F.col("lon") / d) * d + d / 2))
    return (
        with_granularities(located)
        .groupBy("granularity", "window_start", "window_end", "cell_lat", "cell_lon")
        .agg(F.count(F.lit(1)).alias("event_count"),
             F.sum("nummentions").alias("sum_mentions"),
             F.round(F.avg("avgtone"), 4).alias("avg_tone"),
             F.max("ingest_ts").alias("max_ingest_ts"))
    )


def topic_counts(topics):
    return (
        with_granularities(topics)
        .groupBy("granularity", "window_start", "window_end", "topic_type", "topic")
        .agg(F.count(F.lit(1)).alias("doc_count"),
             F.round(F.avg("tone"), 4).alias("avg_tone"),
             F.max("ingest_ts").alias("max_ingest_ts"))
    )


# (kind, table base, key cols, schema, source feed, frame fn, aggregate fn)
SPECS = [
    ("country", "gdelt_window_country_counts", ["granularity", "window_start", "country"],
     COUNTRY_GOLD_SCHEMA, "events", events_frame, country_counts),
    ("category", "gdelt_window_category_counts",
     ["granularity", "window_start", "eventrootcode"],
     CATEGORY_GOLD_SCHEMA, "events", events_frame, category_counts),
    ("geo", "gdelt_window_geo_cells",
     ["granularity", "window_start", "cell_lat", "cell_lon"],
     GEO_GOLD_SCHEMA, "events", events_frame, geo_cells),
    ("topic", "gdelt_window_topic_counts",
     ["granularity", "window_start", "topic_type", "topic"],
     TOPIC_GOLD_SCHEMA, "gkg", gkg_frame, topic_counts),
]


# ------------------------------------------------------------------ sinks --
def merge_to_iceberg(batch, table: str, key_cols, spark: SparkSession):
    """Idempotent upsert via batch staging table (foreachBatch temp views are
    invisible to spark.sql in PySpark 3.5 — same constraint as Silver W4).

    ``batch`` should be persisted: its row count is compared with what the
    staging table returns, and a mismatch aborts the micro-batch (the query
    fails and replays from its checkpoint) instead of silently merging less.
    """
    staging = table + "_batch"
    batch.writeTo(staging).createOrReplace()
    expected, staged = batch.count(), spark.table(staging).count()
    if staged != expected:
        raise RuntimeError("staging {} returned {} rows, batch has {} — refusing "
                           "to MERGE a stale snapshot".format(staging, staged, expected))
    on = " AND ".join("t.{c} = s.{c}".format(c=c) for c in key_cols)
    spark.sql(
        "MERGE INTO {t} AS t USING {s} AS s ON {on} "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *".format(t=table, s=staging, on=on))
    return staged


def emit_to_kafka(batch, topic: str, bootstrap: str, record_type: str, key_cols):
    # Spark 3.5 to_json writes timestamps with a trailing 'Z' that ClickHouse
    # 24.8 JSONEachRow rejects mid-value — render "yyyy-MM-dd HH:mm:ss.SSS".
    key = F.concat_ws("|", F.lit(record_type), *[F.col(c).cast("string") for c in key_cols])
    payload = batch.withColumn("record_type", F.lit(record_type))
    cols = []
    for field in payload.schema.fields:
        col = F.col("`{}`".format(field.name))
        if isinstance(field.dataType, TimestampType):
            col = F.date_format(col, "yyyy-MM-dd HH:mm:ss.SSS")
        cols.append(col.alias(field.name))
    (payload.select(F.to_json(F.struct(*cols)).alias("value"), key.alias("key"))
     .write.format("kafka")
     .option("kafka.bootstrap.servers", bootstrap)
     .option("topic", topic)
     # The changelog is repetitive JSON (~350 B/record, ~10^8 records over
     # 8 weeks of GKG topics): lz4 shrinks it several-fold on every broker
     # replica; ClickHouse's Kafka engine decompresses transparently.
     .option("kafka.compression.type", "lz4")
     .save())


def finalize(df, schema):
    # MERGE ... INSERT */UPDATE SET * binds BY POSITION: reorder to DDL order.
    return (df.withColumn("updated_at", F.current_timestamp())
              .select(*[name for name, _ in schema]))


def make_foreach(spark, kind, table, gold_topic, bootstrap, key_cols, schema):
    def foreach(batch, batch_id):
        t0 = time.time()
        batch = finalize(batch, schema).persist()
        n = batch.count()
        rows_iceberg = None
        if n:
            rows_iceberg = merge_to_iceberg(batch, table, key_cols, spark)
            emit_to_kafka(batch, gold_topic, bootstrap, kind, key_cols)
        batch.unpersist()
        # Format parsed by report_week5.GOLD_LINE — keep stable.
        print("[gold:{}] batch={} records={} iceberg={} runtime={:.1f}s".format(
            kind, batch_id, n, rows_iceberg, time.time() - t0), flush=True)
    return foreach


def start_query(stream, checkpoint_dir, kind, foreach, trigger_stream,
                interval, output_mode, suffix=""):
    # Experiment runs carry their table suffix in the query name
    # (gdelt-gold-country_fault) so their metrics never mix with canonical runs.
    writer = (stream.writeStream
              .foreachBatch(foreach)
              .outputMode(output_mode)
              .option("checkpointLocation", checkpoint_dir)
              .queryName("gdelt-gold-{}{}".format(kind, suffix)))
    if trigger_stream:
        writer = writer.trigger(processingTime="{} seconds".format(interval))
    else:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def ensure_gold_tables(spark, specs, suffix):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    for kind, base, _keys, schema, _feed, _frame, _agg in specs:
        spark.sql(ddl(base + suffix, schema, partition="days(window_start)", ns="gold"))
        spark.sql(ddl(base + "_batch" + suffix, schema, ns="gold"))
        ensure_columns(spark, "lake.gold." + base + suffix, schema)


def main() -> int:
    ap = argparse.ArgumentParser(description="Kafka -> Gold window aggregates")
    ap.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "kafka:29092"))
    ap.add_argument("--topic", default=env("KAFKA_TOPIC", "gdelt-events-raw"))
    ap.add_argument("--gkg-topic", default=env("KAFKA_GKG_TOPIC", "gdelt-gkg-raw"))
    ap.add_argument("--gold-topic", default=env("GOLD_TOPIC", "gdelt-aggregates-gold"))
    ap.add_argument("--group-prefix", default=env("GOLD_GROUP_PREFIX", "gdelt-gold"))
    ap.add_argument("--checkpoint-base",
                    default=env("GOLD_CHECKPOINT_BASE", "/opt/spark/checkpoints"))
    ap.add_argument("--watermark", default=env("GOLD_WATERMARK", "48 hours"))
    ap.add_argument("--max-per-trigger", default=env("GOLD_MAX_PER_TRIGGER", "500000"))
    ap.add_argument("--table-suffix", default=env("GOLD_TABLE_SUFFIX", ""))
    ap.add_argument("--output-mode", default=env("GOLD_OUTPUT_MODE", "update"),
                    choices=["complete", "update"])
    ap.add_argument("--only", default=env("GOLD_ONLY", ""),
                    help="comma list of aggregates to run (country,category,geo,topic)")
    ap.add_argument("--backfill", action="store_true",
                    help="batch-read the whole topics with NO watermark and MERGE "
                         "every window's exact aggregate through the same sinks")
    ap.add_argument("--stream", action="store_true")
    ap.add_argument("--interval", type=int, default=60)
    ap.add_argument("--reset", action="store_true",
                    help="drop the selected Gold tables and delete their streaming "
                         "checkpoints first (schema/state-store changes; clean "
                         "experiment runs). Kafka raw topics are the replay source.")
    ap.add_argument("--reset-only", action="store_true",
                    help="perform --reset (drop tables + checkpoints), recreate the "
                         "empty tables and exit. Use as a separate step before a "
                         "restartable run: a Kubernetes Job re-runs its command when "
                         "the driver pod is replaced, so the main run must NOT carry "
                         "--reset or a restarted driver would wipe its own checkpoint")
    args = ap.parse_args()
    if args.reset_only:
        args.reset = True

    only = {k.strip() for k in args.only.split(",") if k.strip()}
    specs = [s for s in SPECS if not only or s[0] in only]
    if not specs:
        ap.error("--only selected nothing; choose from {}".format([s[0] for s in SPECS]))
    topics = {"events": args.topic, "gkg": args.gkg_topic}
    envelopes = {"events": None, "gkg": gkg_envelope()}

    spark = build_spark("gdelt-gold-aggregations" + args.table_suffix)
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(make_progress_listener("gdelt-gold-"))
    if args.reset:
        for kind, base, *_ in specs:
            for t in (base + args.table_suffix, base + args.table_suffix + "_batch",
                      base + "_batch" + args.table_suffix):
                spark.sql("DROP TABLE IF EXISTS lake.gold.{} PURGE".format(t))
            ckpt = "{}/{}{}".format(args.checkpoint_base, kind, args.table_suffix)
            remove_path(spark, ckpt)
            print("[gold] reset {}: tables dropped, checkpoint {} removed".format(
                kind, ckpt), flush=True)
    ensure_gold_tables(spark, specs, args.table_suffix)
    if args.reset_only:
        print("[gold] reset-only done", flush=True)
        return shutdown(spark, 0)

    if args.backfill:
        for kind, base, key_cols, schema, feed, frame_fn, agg_fn in specs:
            t0 = time.time()
            parsed = raw_batch(spark, args.bootstrap, topics[feed], envelopes[feed])
            batch = finalize(agg_fn(frame_fn(parsed, None)), schema).persist()
            rows = merge_to_iceberg(batch, "lake.gold." + base + args.table_suffix,
                                    key_cols, spark)
            emit_to_kafka(batch, args.gold_topic, args.bootstrap, kind, key_cols)
            batch.unpersist()
            print("[gold:backfill] kind={} rows={} runtime={:.1f}s".format(
                kind, rows, time.time() - t0), flush=True)
        print("[gold] backfill done", flush=True)
        return shutdown(spark, 0)

    queries = []
    for kind, base, key_cols, schema, feed, frame_fn, agg_fn in specs:
        parsed = raw_frame(spark, args.bootstrap, topics[feed],
                           "{}-{}".format(args.group_prefix, kind),
                           args.max_per_trigger, envelopes[feed])
        stream = agg_fn(frame_fn(parsed, args.watermark))
        foreach = make_foreach(spark, kind, "lake.gold." + base + args.table_suffix,
                               args.gold_topic, args.bootstrap, key_cols, schema)
        ckpt = "{}/{}{}".format(args.checkpoint_base, kind, args.table_suffix)
        planned, committed = checkpoint_state(spark, ckpt)
        if planned is None:
            print("[gold:resume] kind={} fresh checkpoint".format(kind), flush=True)
        else:
            # planned > committed: that batch was interrupted and is re-run now
            print("[gold:resume] kind={} last_planned={} last_committed={} replay={}".format(
                kind, planned, committed,
                planned if committed is None or planned > committed else "none"), flush=True)
        queries.append(start_query(
            stream, ckpt, kind, foreach, args.stream, args.interval, args.output_mode,
            args.table_suffix))
    for q in queries:
        q.awaitTermination()
    # awaitTermination returns normally even when a query FAILED — surface
    # exceptions via StreamingQuery.exception() (PySpark has no lastError).
    failed = []
    for q in queries:
        try:
            exc = q.exception()
        except Exception:  # gateway teardown races — keep the verdict safe
            exc = None
        if exc is not None:
            failed.append((q.name, exc))
    for name, exc in failed:
        print("[gold] FAILED query={}: {}".format(name, exc), flush=True)
    print("[gold] done", flush=True)
    return shutdown(spark, 1 if failed else 0)


if __name__ == "__main__":
    sys.exit(main())
