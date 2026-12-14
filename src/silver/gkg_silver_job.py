#!/usr/bin/env python3
"""
GKG Silver builder: Kafka (gdelt-gkg-raw) -> Iceberg (lake.silver.gdelt_gkg).

One row per news article from the GDELT 2.0 Global Knowledge Graph, typed and
normalized from the slim Kafka projection (see common/gdelt_columns
GKG_KAFKA_FIELDS):

  * pub_time        GKG `date` (YYYYMMDDHHMMSS UTC, the 15-min slot) — the
                    event time of every GKG-derived Gold window
  * themes / persons / organizations   ARRAY<STRING> (V1 lists, de-duplicated)
  * locations       ARRAY<STRUCT<type, fullname, countrycode, adm1code, lat,
                    lon, featureid>>
  * tone/positive/negative/polarity/word_count  from V2Tone

Validation flags (rows are KEPT, flagged; `is_valid` = no hard flag):
  hard  missing_pub_time, pub_time_not_slot (article date outside its source
        file's slot), out_of_range_tone, missing_document_url
  info  no_themes (~12% of articles carry no theme — counted, not invalid)

Deduplication: row_number() per (gkgrecordid) inside each micro-batch plus
Iceberg MERGE on (gkgrecordid, pub_date) across batches — replays and
re-ingestion are idempotent, exactly like the Events Silver build. The first
copy wins everywhere (same rule as the Gold topic query).

Modes: --once (default; availableNow drain) | --stream --interval N | --rebuild.
"""

import argparse
import os
import sys
import time

from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.gdelt_columns import GKG_RAW_PREFIX  # noqa: E402
from common.pipeline import (  # noqa: E402
    LOCATION_STRUCT, build_spark, ddl, env, gkg_envelope, gkg_parts, raw_frame,
)

# Lineage URIs name the raw zone where it really lives (gs:// on GKE).
RAW_URI_SCHEME = "gs" if os.getenv("RAW_STORE", "s3").lower() == "gcs" else "s3"

TABLE = "lake.silver.gdelt_gkg"
STAGING = "lake.silver.gdelt_gkg_staging"

GKG_SILVER_SCHEMA = [
    ("gkgrecordid", "STRING"), ("pub_date", "DATE"), ("pub_time", "TIMESTAMP"),
    ("ingest_date", "DATE"), ("source_file", "STRING"),
    ("source_collection", "INT"), ("source_name", "STRING"),
    ("document_url", "STRING"),
    ("themes", "ARRAY<STRING>"), ("persons", "ARRAY<STRING>"),
    ("organizations", "ARRAY<STRING>"),
    ("locations", "ARRAY<{}>".format(LOCATION_STRUCT)),
    ("n_themes", "INT"), ("n_persons", "INT"), ("n_organizations", "INT"),
    ("n_locations", "INT"),
    ("tone", "DOUBLE"), ("positive", "DOUBLE"), ("negative", "DOUBLE"),
    ("polarity", "DOUBLE"), ("word_count", "INT"),
    ("dq_flags", "ARRAY<STRING>"), ("is_valid", "BOOLEAN"),
    ("kafka_partition", "INT"), ("kafka_offset", "BIGINT"),
    ("kafka_timestamp", "TIMESTAMP"), ("raw_s3_key", "STRING"),
    ("processed_at", "TIMESTAMP"),
]
INFO_FLAGS = ["no_themes"]


def gkg_silver_frame(parsed, raw_bucket: str):
    raw = F.col("e.raw")
    g = gkg_parts(raw)
    source_file = F.col("e.source_file")
    slot = F.to_timestamp(source_file, "yyyyMMddHHmmss")
    flags = [
        F.when(g.pub_time.isNull(), F.lit("missing_pub_time")),
        F.when(g.pub_time.isNotNull() & slot.isNotNull()
               & ((g.pub_time > slot)
                  | (g.pub_time < slot - F.expr("INTERVAL 15 MINUTES"))),
               F.lit("pub_time_not_slot")),
        F.when(g.tone.isNotNull() & ((g.tone < -100) | (g.tone > 100)),
               F.lit("out_of_range_tone")),
        F.when(raw["documentidentifier"].isNull(), F.lit("missing_document_url")),
        F.when(F.size(g.themes) == 0, F.lit("no_themes")),
    ]
    dq = F.array_compact(F.array(*flags))
    hard = F.array_except(dq, F.array(*[F.lit(f) for f in INFO_FLAGS]))
    raw_key = F.concat(
        F.lit("{}://{}/{}".format(RAW_URI_SCHEME, raw_bucket, GKG_RAW_PREFIX)),
        F.substring(source_file, 1, 4), F.lit("/"),
        F.substring(source_file, 5, 2), F.lit("/"),
        F.substring(source_file, 7, 2), F.lit("/"),
        source_file, F.lit(".gkg.csv.zip"))
    sel = {
        "gkgrecordid": raw["gkgrecordid"],
        "pub_date": g.pub_time.cast("date"),
        "pub_time": g.pub_time,
        "ingest_date": F.to_date(F.col("e.ingest_date"), "yyyy-MM-dd"),
        "source_file": source_file,
        "source_collection": raw["sourcecollectionidentifier"].cast("int"),
        "source_name": raw["sourcecommonname"],
        "document_url": raw["documentidentifier"],
        "themes": g.themes, "persons": g.persons,
        "organizations": g.organizations, "locations": g.locations,
        "n_themes": F.size(g.themes), "n_persons": F.size(g.persons),
        "n_organizations": F.size(g.organizations),
        "n_locations": F.size(g.locations),
        "tone": g.tone, "positive": g.positive, "negative": g.negative,
        "polarity": g.polarity, "word_count": g.word_count,
        "dq_flags": dq, "is_valid": F.size(hard) == 0,
        "kafka_partition": F.col("kafka_partition"),
        "kafka_offset": F.col("kafka_offset"),
        "kafka_timestamp": F.col("kafka_timestamp"),
        "raw_s3_key": raw_key,
        "processed_at": F.current_timestamp(),
    }
    return parsed.select(*[sel[n].alias(n) for n, _ in GKG_SILVER_SCHEMA])


def merge_batch(batch, batch_id, spark, raw_bucket):
    t0 = time.time()
    received = batch.count()
    silver = gkg_silver_frame(batch.filter(F.col("e.raw").isNotNull()), raw_bucket)
    # Keep the FIRST copy of a repeated gkgrecordid (GDELT re-emits ~1 in
    # 10^4 articles, sometimes with a different theme list). Across batches
    # the MERGE below only inserts, i.e. also first-wins, and the Gold topic
    # query's dropDuplicatesWithinWatermark keeps the first arrival too —
    # latest-wins here left Gold and Silver 693 theme assignments apart.
    w = Window.partitionBy("gkgrecordid").orderBy(
        F.col("kafka_timestamp").asc(), F.col("kafka_offset").asc())
    deduped = (silver.filter(F.col("gkgrecordid").isNotNull())
               .withColumn("_rn", F.row_number().over(w))
               .filter("_rn = 1").drop("_rn"))
    deduped.writeTo(STAGING).createOrReplace()
    before = spark.table(TABLE).count()
    spark.sql(
        "MERGE INTO {t} AS t USING {s} AS s "
        "ON t.gkgrecordid = s.gkgrecordid AND t.pub_date <=> s.pub_date "
        "WHEN NOT MATCHED THEN INSERT *".format(t=TABLE, s=STAGING))
    new = spark.table(TABLE).count() - before
    print("[gkg-silver] batch={} received={} new={} runtime={:.1f}s".format(
        batch_id, received, new, time.time() - t0), flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description="Kafka GKG -> Iceberg Silver")
    ap.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "kafka:29092"))
    ap.add_argument("--topic", default=env("KAFKA_GKG_TOPIC", "gdelt-gkg-raw"))
    ap.add_argument("--group-id", default=env("GKG_SILVER_GROUP_ID", "gdelt-gkg-silver"))
    ap.add_argument("--checkpoint", default=env(
        "GKG_SILVER_CHECKPOINT", "/opt/spark/checkpoints/gkg-silver"))
    ap.add_argument("--raw-bucket", default=env("S3_RAW_BUCKET", "gdelt-raw"))
    ap.add_argument("--max-per-trigger", default=env("SILVER_MAX_PER_TRIGGER", "2000000"))
    ap.add_argument("--stream", action="store_true")
    ap.add_argument("--interval", type=int, default=60)
    ap.add_argument("--rebuild", action="store_true",
                    help="drop the GKG Silver tables first (re-materialize)")
    args = ap.parse_args()

    spark = build_spark("gdelt-gkg-silver")
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    if args.rebuild:
        for t in (TABLE, STAGING):
            spark.sql("DROP TABLE IF EXISTS {}".format(t))
    spark.sql(ddl("gdelt_gkg", GKG_SILVER_SCHEMA, partition="days(pub_time)"))

    stream = raw_frame(spark, args.bootstrap, args.topic, args.group_id,
                       args.max_per_trigger, envelope=gkg_envelope())
    writer = (stream.writeStream
              .foreachBatch(lambda b, i: merge_batch(b, i, spark, args.raw_bucket))
              .outputMode("append")
              .queryName("gdelt-gkg-silver")
              .option("checkpointLocation",
                      args.checkpoint + ("-rebuild-{}".format(int(time.time()))
                                         if args.rebuild else "")))
    writer = (writer.trigger(processingTime="{} seconds".format(args.interval))
              if args.stream else writer.trigger(availableNow=True))
    q = writer.start()
    q.awaitTermination()
    exc = q.exception()
    spark.stop()
    if exc is not None:
        print("[gkg-silver] FAILED: {}".format(exc), flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
