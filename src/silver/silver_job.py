#!/usr/bin/env python3
"""
GDELT Silver builder: Kafka (gdelt-events-raw) -> Iceberg (lake.silver.gdelt_events).

Reads the raw Kafka envelope {"ingest_date", "source_file", "raw": {61 cols}}
(GDELT 2.0 Events, one source file per 15 minutes) with an explicit schema (no
inference), validates and types every row, then upserts into an Iceberg v2
table partitioned by event date:

  * timestamp validation — event_time = `dateadded` (YYYYMMDDHHMMSS UTC, the
    15-min slot in which the event first appeared in the news; unparseable ->
    flag). occurred_date = `sqldate` (day the event happened). `fractiondate`
    is GDELT's decimal-year approximation `year + ((month-1)*30+day)/365`
    (20231226 -> 2023.9753), cross-checked against `sqldate` (mismatch ->
    flag); an occurred_date after the publication date is flagged too
  * country-code validation — actor codes vs ISO 3166-1 alpha-3, geo codes vs
    the GDELT Geo/FIPS-style alpha-2 set (unknown -> flag, never dropped)
  * numeric/range validation for goldstein/tone/counts/coordinates
  * deduplication — row_number() inside each micro-batch, plus Iceberg
    MERGE INTO on (globaleventid, event_date) across batches/replay runs, so
    the Silver build is idempotent: re-running ingestion + this job cannot
    create duplicate Silver rows.

Flagged rows are KEPT (dq_flags array + is_valid boolean) — the DQ report
quantifies them; quarantining decisions stay visible and reversible.

Runs inside the gdelt-spark compose service (see scripts/build_silver.sh).
Modes:  --once (default: earliest->latest, then exit)  |  --stream --interval N.
"""

import argparse
import os
import sys
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.gdelt_columns import GDELT_EVENT_COLS, RAW_PREFIX  # noqa: E402
from common.pipeline import (  # noqa: E402
    build_spark, ddl, env, event_parts, raw_frame,
)
from silver.validators import (  # noqa: E402
    CAMEO_ROOTS,
    KNOWN_ACTOR3,
    KNOWN_GEO2,
)

# Lineage URIs name the raw zone where it really lives (gs:// on GKE).
RAW_URI_SCHEME = "gs" if os.getenv("RAW_STORE", "s3").lower() == "gcs" else "s3"

# --- final Silver column contract: (name, DDL type), SELECT must match order ---
ACTOR_STR_COLS = [
    "actor1code", "actor1name", "actor1countrycode", "actor1knowngroupcode",
    "actor1ethniccode", "actor1religion1code", "actor1religion2code",
    "actor1type1code", "actor1type2code", "actor1type3code",
    "actor2code", "actor2name", "actor2countrycode", "actor2knowngroupcode",
    "actor2ethniccode", "actor2religion1code", "actor2religion2code",
    "actor2type1code", "actor2type2code", "actor2type3code",
]
GEO_COLS = ["type", "fullname", "countrycode", "adm1code", "adm2code", "lat", "long",
            "featureid"]
GEO_PREFIXES = ["actor1geo", "actor2geo", "actiongeo"]
# featureid stays STRING: GNS/GNIS ids are numeric, but country/ADM1-level
# matches carry the alphanumeric country/ADM1 code (e.g. "UK"), which a
# BIGINT cast would silently null out.
GEO_TYPES = {"lat": "DOUBLE", "long": "DOUBLE"}


def _geo_cols():
    for prefix in GEO_PREFIXES:
        for g in GEO_COLS:
            yield (prefix + "_" + g, GEO_TYPES.get(g, "STRING"))


SILVER_SCHEMA = (
    [("globaleventid", "BIGINT"), ("event_date", "DATE"), ("event_time", "TIMESTAMP"),
     ("occurred_date", "DATE"), ("ingest_date", "DATE"), ("source_file", "STRING"),
     ("sqldate", "INT"), ("monthyear", "INT"),
     ("year", "INT"), ("fractiondate", "DOUBLE")]
    + [(c, "STRING") for c in ACTOR_STR_COLS]
    + [("isrootevent", "BOOLEAN"), ("eventcode", "STRING"),
       ("eventbasecode", "STRING"), ("eventrootcode", "STRING"),
       ("cameo_root_label", "STRING"), ("quadclass", "INT"),
       ("goldsteinscale", "DOUBLE"), ("nummentions", "INT"),
       ("numsources", "INT"), ("numarticles", "INT"), ("avgtone", "DOUBLE")]
    + list(_geo_cols())
    + [("dateadded", "BIGINT"), ("sourceurl", "STRING"),
       ("dq_flags", "ARRAY<STRING>"), ("is_valid", "BOOLEAN"),
       ("source_topic", "STRING"), ("kafka_partition", "INT"),
       ("kafka_offset", "BIGINT"), ("kafka_timestamp", "TIMESTAMP"),
       ("raw_s3_key", "STRING"), ("processed_at", "TIMESTAMP")]
)
# 61 raw columns (all covered; `ingest_date`/`source_file` are envelope
# metadata, not raw) + 14 derived/audit columns (event_time/date,
# occurred_date, envelope metadata, cameo label, dq flags, lineage)
assert len(SILVER_SCHEMA) == len(GDELT_EVENT_COLS) + 14, \
    "Silver contract drifted from 61 raw + 14 derived/audit cols"
assert len(set(n for n, _ in SILVER_SCHEMA)) == len(SILVER_SCHEMA), "duplicate column names"
assert set(GDELT_EVENT_COLS) <= set(n for n, _ in SILVER_SCHEMA), "raw column missing from Silver"

JOB_RUNS_SCHEMA = [
    ("run_id", "STRING"), ("run_ts", "TIMESTAMP"), ("input_topic", "STRING"),
    ("batch_id", "BIGINT"), ("rows_received", "BIGINT"),
    ("rows_unparsed", "BIGINT"), ("rows_deduplicated", "BIGINT"),
    ("rows_new", "BIGINT"), ("rows_already_present", "BIGINT"),
    ("runtime_seconds", "DOUBLE"),
]


def ensure_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql(ddl("gdelt_events", SILVER_SCHEMA, partition="days(event_time)"))
    spark.sql(ddl("gdelt_job_runs", JOB_RUNS_SCHEMA))


def silver_frame(parsed, topic: str, raw_bucket: str):
    """Envelope rows (parsed only) -> typed + validated Silver columns."""
    raw = F.col("e.raw")
    # Shared with the Gold streaming job — one implementation of GDELT's
    # time semantics (common/pipeline.py).
    tp = event_parts(raw)
    event_time, sqldate_parsed, fd = tp.event_time, tp.occurred_date, tp.fractiondate

    event_date = event_time.cast("date")
    gid = raw["globaleventid"].cast("bigint")

    df = parsed \
        .withColumn("quadclass_i", raw["quadclass"].cast("int")) \
        .withColumn("nummentions_i", raw["nummentions"].cast("int")) \
        .withColumn("numsources_i", raw["numsources"].cast("int")) \
        .withColumn("numarticles_i", raw["numarticles"].cast("int"))

    def num(colname):
        return raw[colname].cast("double")

    def bad_count(name):
        c = F.col(name)
        return c.isNotNull() & (c < F.lit(0))

    known_a3 = sorted(KNOWN_ACTOR3)
    known_g2 = sorted(KNOWN_GEO2)
    cameo = F.create_map(*[x for kv in sorted(CAMEO_ROOTS.items())
                           for x in (F.lit(kv[0]), F.lit(kv[1]))])

    flags = [
        F.when(gid.isNull() & raw["globaleventid"].isNotNull(),
               F.lit("invalid_globaleventid")),
        F.when(event_time.isNull(), F.lit("missing_event_time")),
        F.when(sqldate_parsed.isNull() & raw["sqldate"].isNotNull(),
               F.lit("invalid_sqldate")),
        F.when(tp.fractiondate_mismatch, F.lit("fractiondate_mismatch")),
        F.when(sqldate_parsed > F.to_date(event_time),
               F.lit("occurred_after_dateadded")),
        # 3-digit CAMEO root plus GDELT's 4-digit extended event codes
        F.when(raw["eventcode"].isNotNull() & ~raw["eventcode"].rlike("^[0-9]{3,4}$"),
               F.lit("invalid_eventcode")),
        F.when(F.col("quadclass_i").isNotNull()
               & ((F.col("quadclass_i") < F.lit(0)) | (F.col("quadclass_i") > F.lit(4))),
               F.lit("invalid_quadclass")),
        F.when(num("goldsteinscale").isNotNull()
               & ((num("goldsteinscale") < F.lit(-10)) | (num("goldsteinscale") > F.lit(10))),
               F.lit("out_of_range_goldstein")),
        F.when(num("avgtone").isNotNull()
               & ((num("avgtone") < F.lit(-100)) | (num("avgtone") > F.lit(100))),
               F.lit("out_of_range_avgtone")),
        F.when(bad_count("nummentions_i") | bad_count("numsources_i") | bad_count("numarticles_i"),
               F.lit("negative_event_counts")),
        F.when(raw["sourceurl"].isNull(), F.lit("missing_sourceurl")),
    ]
    for actor_col in ("actor1countrycode", "actor2countrycode"):
        c = raw[actor_col]
        flags.append(F.when(c.isNotNull() & ~c.rlike("^[A-Z]{3}$"),
                            F.lit("invalid_" + actor_col)))
        flags.append(F.when(c.isNotNull() & c.rlike("^[A-Z]{3}$") & ~c.isin(known_a3),
                            F.lit("unknown_" + actor_col)))
    for p in GEO_PREFIXES:
        c = raw[p + "_countrycode"]
        flags.append(F.when(c.isNotNull() & ~c.rlike("^[A-Z]{2}$"),
                            F.lit("invalid_" + p + "_countrycode")))
        flags.append(F.when(c.isNotNull() & c.rlike("^[A-Z]{2}$") & ~c.isin(known_g2),
                            F.lit("unknown_" + p + "_countrycode")))
        lat, lon = raw[p + "_lat"].cast("double"), raw[p + "_long"].cast("double")
        flags.append(F.when(((lat.isNotNull() & ((lat < F.lit(-90)) | (lat > F.lit(90))))
                             | (lon.isNotNull() & ((lon < F.lit(-180)) | (lon > F.lit(180))))),
                            F.lit("invalid_" + p + "_coordinates")))

    dq_flags = F.array_compact(F.array(*flags))
    ingest_date_str = F.col("e.ingest_date")
    source_file = F.col("e.source_file")
    # Same layout as common.gdelt_columns.raw_s3_key (Python side).
    raw_key = F.concat(
        F.lit("{}://{}/{}".format(RAW_URI_SCHEME, raw_bucket, RAW_PREFIX)),
        F.substring(source_file, 1, 4), F.lit("/"),
        F.substring(source_file, 5, 2), F.lit("/"),
        F.substring(source_file, 7, 2), F.lit("/"),
        source_file, F.lit(".export.CSV.zip"),
    )

    select = {
        "globaleventid": gid,
        "event_date": event_date,
        "event_time": event_time,
        "occurred_date": sqldate_parsed,
        "ingest_date": F.to_date(ingest_date_str, "yyyy-MM-dd"),
        "source_file": source_file,
        "sqldate": raw["sqldate"].cast("int"),
        "monthyear": raw["monthyear"].cast("int"),
        "year": raw["year"].cast("int"),
        "fractiondate": fd,
        "isrootevent": F.when(raw["isrootevent"] == F.lit("1"), F.lit(True))
                        .when(raw["isrootevent"] == F.lit("0"), F.lit(False)),
        "eventcode": raw["eventcode"],
        "eventbasecode": raw["eventbasecode"],
        "eventrootcode": raw["eventrootcode"],
        "cameo_root_label": cameo[raw["eventrootcode"]],
        "quadclass": F.col("quadclass_i"),
        "goldsteinscale": num("goldsteinscale"),
        "nummentions": F.col("nummentions_i"),
        "numsources": F.col("numsources_i"),
        "numarticles": F.col("numarticles_i"),
        "avgtone": num("avgtone"),
        "dateadded": raw["dateadded"].cast("bigint"),
        "sourceurl": raw["sourceurl"],
        "dq_flags": dq_flags,
        "is_valid": F.size(dq_flags) == F.lit(0),
        "source_topic": F.lit(topic),
        "kafka_partition": F.col("kafka_partition"),
        "kafka_offset": F.col("kafka_offset"),
        "kafka_timestamp": F.col("kafka_timestamp"),
        "raw_s3_key": raw_key,
        "processed_at": F.current_timestamp(),
    }
    for c in ACTOR_STR_COLS:
        select[c] = raw[c]
    for name, _t in _geo_cols():
        suffix = name.rsplit("_", 1)[1]
        col_expr = raw[name]
        if suffix in ("lat", "long"):
            col_expr = col_expr.cast("double")
        select[name] = col_expr

    return df.select(*[select[n].alias(n) for n, _ in SILVER_SCHEMA])


def merge_batch(batch, batch_id, spark: SparkSession, topic: str,
                raw_bucket: str, run_id: str) -> None:
    """One streaming micro-batch -> deduped, validated, upserted into Silver."""
    t0 = time.time()
    received = batch.count()
    unparsed = batch.filter(F.col("e.raw").isNull()).count()
    parsed_rows = batch.filter(F.col("e.raw").isNotNull())
    silver = silver_frame(parsed_rows, topic, raw_bucket)

    w = Window.partitionBy("globaleventid", "event_date").orderBy(
        F.col("kafka_timestamp").desc(), F.col("kafka_offset").desc())
    # NOTE: rows whose event_time failed to parse carry event_date=NULL. Window
    # partitioning groups NULLs, so same-batch dupes still collapse; the MERGE
    # key cannot match NULLs across batches, so reprocessing a *previously
    # ingested* unparsable-date row could re-insert it. Flagged rows are rare
    # and counted in the DQ report; revisit with a surrogate key if stream
    # mode (W5) starts ingesting overlapping replay ranges.
    deduped = silver.withColumn("_rn", F.row_number().over(w)) \
                    .filter(F.col("_rn") == 1).drop("_rn")
    rows_deduped = deduped.count()

    target = spark.table("lake.silver.gdelt_events")
    already = deduped.join(
        target.select("globaleventid", "event_date"),
        on=["globaleventid", "event_date"], how="inner").count()

    # PySpark 3.5 note: temp views created inside foreachBatch are NOT visible
    # to spark.sql() in the same callback, so the MERGE source is a real
    # Iceberg table overwritten with the current batch (also handy for
    # inspecting the last batch that landed).
    deduped.writeTo("lake.silver.gdelt_events_staging").createOrReplace()
    spark.sql(
        "MERGE INTO lake.silver.gdelt_events AS t "
        "USING lake.silver.gdelt_events_staging AS s "
        "ON t.globaleventid = s.globaleventid AND t.event_date = s.event_date "
        "WHEN NOT MATCHED THEN INSERT *")

    metrics = [(run_id, datetime.now(timezone.utc), topic, batch_id, received,
                unparsed, rows_deduped, rows_deduped - already, already,
                round(time.time() - t0, 3))]
    cols = [c for c, _ in JOB_RUNS_SCHEMA]
    spark.createDataFrame(metrics, schema=cols) \
         .writeTo("lake.silver.gdelt_job_runs").append()
    print("[silver] batch={} received={} unparsed={} deduped={} new={} "
          "already_present={} runtime={:.1f}s".format(
              batch_id, received, unparsed, rows_deduped,
              rows_deduped - already, already, time.time() - t0), flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description="Kafka -> Iceberg Silver builder")
    ap.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "kafka:29092"))
    ap.add_argument("--topic", default=env("KAFKA_TOPIC", "gdelt-events-raw"))
    ap.add_argument("--group-id", default=env("SILVER_GROUP_ID", "gdelt-silver-builder"))
    ap.add_argument("--raw-bucket", default=env("S3_RAW_BUCKET", "gdelt-raw"))
    ap.add_argument("--max-per-trigger", default=env("SILVER_MAX_PER_TRIGGER", "2000000"))
    ap.add_argument("--stream", action="store_true",
                    help="stay running, processing new Kafka records every --interval seconds")
    ap.add_argument("--interval", type=int, default=60, help="stream trigger interval (s)")
    ap.add_argument("--checkpoint", default=env(
        "SILVER_CHECKPOINT", "/opt/spark/checkpoints/silver"),
        help="streaming checkpoint: a re-run reads only offsets not yet "
             "processed (without it every run re-scanned the whole topic — "
             "35 min of already_present rows for 8 weeks of Events)")
    ap.add_argument("--rebuild", action="store_true",
                    help="DROP gdelt_events/gdelt_job_runs before building — for logic "
                         "changes that invalidate already-materialized rows (MERGE only "
                         "inserts, so it can never revise a row written by older logic)")
    args = ap.parse_args()

    once = not args.stream
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    if args.rebuild:
        # Staging included: its metadata can also dangle (e.g. after an
        # object-store loss), and createOrReplace recreates it per batch.
        for t in ("gdelt_events", "gdelt_job_runs", "gdelt_events_staging"):
            try:
                spark.sql("DROP TABLE IF EXISTS lake.silver.{}".format(t))
            except Exception as exc:  # noqa: BLE001
                if "NotFoundException" in str(type(exc)) or "does not exist" in str(exc):
                    raise RuntimeError(
                        "lake.silver.{} metadata pointer dangles (object store "
                        "lost files?). Run scripts/reset_lake.sh to purge the "
                        "catalog, then re-run with --rebuild.".format(t)) from exc
                raise
    ensure_tables(spark)

    run_id = str(uuid.uuid4())
    stream = raw_frame(spark, args.bootstrap, args.topic, args.group_id,
                       args.max_per_trigger)

    def foreach(batch, bid):
        merge_batch(batch, bid, spark, args.topic, args.raw_bucket, run_id)

    writer = (stream.writeStream
              .foreachBatch(foreach)
              .outputMode("append")
              .queryName("gdelt-silver-build")
              # --rebuild re-reads the whole topic under a fresh checkpoint.
              .option("checkpointLocation",
                      args.checkpoint + ("-rebuild-{}".format(int(time.time()))
                                         if args.rebuild else "")))
    if once:
        # Drain everything currently in the topic, then terminate (snapshot mode).
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="{} seconds".format(args.interval))
    query = writer.start()
    query.awaitTermination()
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
