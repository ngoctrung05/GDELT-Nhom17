"""Shared Spark plumbing for the Silver and Gold stages.

Why this lives in ``src/common``: both stages consume the identical Kafka
envelope and must derive ``event_time`` with identical semantics. Divergence
here would silently break Silver↔Gold reconciliation, so there is exactly one
implementation (``event_parts``).

GDELT 2.0 time semantics (verified on real 15-min exports, 2024–2025):
  * ``dateadded``    YYYYMMDDHHMMSS UTC — the 15-minute publication slot in
                     which GDELT first saw the event in the news. This is the
                     pipeline's EVENT TIME: windows, watermarks and burst
                     detection are about news attention, i.e. when coverage
                     appeared.
  * ``sqldate``      YYYYMMDD — the date the event itself occurred (day
                     resolution only; may lie days/months before
                     ``dateadded`` when old events are re-reported). Kept as
                     ``occurred_date``.
  * ``fractiondate`` NOT a time of day. GDELT's decimal-year approximation
                     ``year + ((month-1)*30 + day)/365`` rounded to 4
                     decimals, a pure function of ``sqldate`` (e.g.
                     20240102 -> 2024.0055, 20231226 -> 2023.9753). Used only
                     as a consistency check. (W4/W5 mis-read it as a
                     fraction of the day and fabricated intra-day times.)
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.gdelt_columns import GDELT_EVENT_COLS, GKG_KAFKA_FIELDS
# raw_struct_schema stays in validators (it is the row-contract definition);
# gdelt_columns.py must keep zero pyspark imports because the host-side
# producer imports it. validators imports nothing from common -> no cycle.
from silver.validators import raw_struct_schema


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


def build_spark(app_name: str = "gdelt-lake-job") -> SparkSession:
    """SparkSession with the `lake` Iceberg catalog.

    Storage backend (``LAKE_FILE_IO``):
      * ``s3``  (default) — S3FileIO against ``S3_ENDPOINT_URL`` (LocalStack in
        Compose/k3d, any S3-compatible store);
      * ``gcs`` — GCSFileIO against Google Cloud Storage (GKE deployment):
        warehouse ``gs://<bucket>/warehouse``, credentials from Application
        Default Credentials — on GKE the Workload Identity metadata server
        (no key file), elsewhere ``GOOGLE_APPLICATION_CREDENTIALS``.
    With ``gcs`` (or a key file) the Hadoop GCS connector is configured too, so
    streaming checkpoints can live on ``gs://`` (shared by the driver and
    every executor pod).
    """
    file_io = env("LAKE_FILE_IO", "s3")
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.catalog-impl",
                "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.lake.uri",
                env("LAKE_CATALOG_URI", "jdbc:postgresql://lake-catalog:5432/iceberg"))
        .config("spark.sql.catalog.lake.jdbc.user", env("LAKE_CATALOG_USER", "iceberg"))
        .config("spark.sql.catalog.lake.jdbc.password",
                env("LAKE_CATALOG_PASSWORD", "iceberg"))
        .config("spark.sql.catalog.lake.warehouse",
                env("LAKE_WAREHOUSE", "s3://gdelt-lake/warehouse"))
        # No catalog-level Table caching: concurrent queries createOrReplace
        # their staging tables, and a cached (pre-replace, empty) staging
        # snapshot made MERGE silently insert nothing (measured W6: geo staging
        # held 61,342 rows, MERGE read 0). Every lookup now loads fresh
        # metadata from the JDBC catalog — a few ms per statement.
        .config("spark.sql.catalog.lake.cache-enabled", "false")
    )
    if file_io == "gcs":
        builder = (builder
                   .config("spark.sql.catalog.lake.io-impl",
                           "org.apache.iceberg.gcp.gcs.GCSFileIO")
                   .config("spark.sql.catalog.lake.gcs.project-id", env("GCP_PROJECT", "")))
    else:
        builder = (
            builder
            .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config("spark.sql.catalog.lake.s3.endpoint",
                    env("S3_ENDPOINT_URL", "http://s3:4566"))
            .config("spark.sql.catalog.lake.s3.path-style-access", "true")
            .config("spark.sql.catalog.lake.s3.access-key-id",
                    env("S3_ACCESS_KEY_ID", "test"))
            .config("spark.sql.catalog.lake.s3.secret-access-key",
                    env("S3_SECRET_ACCESS_KEY", "test"))
            .config("spark.sql.catalog.lake.client.region", env("S3_REGION", "us-east-1"))
            # S3-compatible gateways reject the AWS SDK's default trailing
            # checksums/chunked encoding; Iceberg exposes both switches for
            # this. (Property spelling changed across Iceberg versions;
            # unknown catalog options are ignored, so set both.)
            .config("spark.sql.catalog.lake.s3.checksums-enabled", "false")
            .config("spark.sql.catalog.lake.s3.checksum-enabled", "false")
            .config("spark.sql.catalog.lake.s3.chunked-encoding-enabled", "false"))
    keyfile = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "")
    if file_io == "gcs" or keyfile:
        # Hadoop GCS connector (gcs-connector-hadoop3 shaded jar in the image)
        # for gs:// checkpoint locations. spark.hadoop.* reaches executors too.
        # Without a key file the connector falls back to the metadata server
        # (GKE Workload Identity).
        builder = (
            builder
            .config("spark.hadoop.fs.gs.impl",
                    "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
            .config("spark.hadoop.fs.AbstractFileSystem.gs.impl",
                    "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
            .config("spark.hadoop.fs.gs.project.id", env("GCP_PROJECT", ""))
            .config("spark.hadoop.google.cloud.auth.service.account.enable", "true"))
        if keyfile:
            builder = builder.config(
                "spark.hadoop.google.cloud.auth.service.account.json.keyfile", keyfile)
    if env("SPARK_STATE_STORE", "rocksdb") == "rocksdb":
        # Off-heap state: the Gold topic query keeps ~10^6 (window, topic)
        # groups open under a 48 h watermark, which the default in-memory
        # HDFS-backed store would hold on the driver/executor heap.
        # Changelog checkpointing commits only the delta per batch (cheaper
        # checkpoints, faster W11 recovery). NOTE: a checkpoint written by
        # one provider cannot be resumed by the other.
        builder = (builder
                   .config("spark.sql.streaming.stateStore.providerClass",
                           "org.apache.spark.sql.execution.streaming.state."
                           "RocksDBStateStoreProvider")
                   .config("spark.sql.streaming.stateStore.rocksdb."
                           "changelogCheckpointing.enabled", "true")
                   # Unbounded, every state-store partition (8 shuffle
                   # partitions x 4 queries, + the GKG dedup) gets its own
                   # write buffers and block cache: on 8 weeks of GKG the
                   # executors outgrew a 4 GiB pod and were OOMKilled. Bound
                   # them to one shared pool per executor (fits the overhead).
                   .config("spark.sql.streaming.stateStore.rocksdb."
                           "boundedMemoryUsage", "true")
                   .config("spark.sql.streaming.stateStore.rocksdb."
                           "maxMemoryUsageMB", env("SPARK_ROCKSDB_MAX_MB", "1024")))
    return builder.getOrCreate()


def remove_path(spark: SparkSession, path: str) -> None:
    """Recursively delete a checkpoint directory, local or remote.

    Local paths (Compose named volume, k3d PVC) use shutil; URIs such as
    ``gs://bucket/checkpoints/topic`` (GKE) go through the Hadoop FileSystem
    of the running JVM, so ``--reset`` works on every deployment target.
    """
    if "://" not in path:
        import shutil
        shutil.rmtree(path, ignore_errors=True)
        return
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(hpath):
        fs.delete(hpath, True)


def _envelope() -> str:
    return ("struct<envelope_version:int, ingest_date:string, source_file:string, "
            "raw:{}>".format(raw_struct_schema(GDELT_EVENT_COLS)))


def gkg_envelope() -> str:
    """Envelope on gdelt-gkg-raw (slim GKG projection, all strings)."""
    return ("struct<envelope_version:int, feed:string, ingest_date:string, "
            "source_file:string, raw:{}>".format(raw_struct_schema(GKG_KAFKA_FIELDS)))


def raw_frame(spark: SparkSession, bootstrap: str, topic: str, group: str,
              max_per_trigger: str, envelope: str = None):
    """Kafka -> parsed envelope DataFrame (streaming).

    ``envelope`` defaults to the Events envelope; pass gkg_envelope() for the
    GKG topic.
    """
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("kafka.group.id", group)
        .option("startingOffsets", env("STREAM_STARTING_OFFSETS", "earliest"))
        .option("maxOffsetsPerTrigger", max_per_trigger)
        .option("failOnDataLoss", "false")
    )
    df = reader.load()
    return df.select(
        F.from_json(F.col("value").cast("string"), envelope or _envelope()).alias("e"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )


def raw_batch(spark: SparkSession, bootstrap: str, topic: str, envelope: str = None):
    """Kafka -> parsed envelope DataFrame (BATCH, earliest..latest).

    The Gold backfill path: batch-mode reads the whole topic in one pass
    with no watermark, so every window — including ones no streaming
    watermark ever closed — gets its exact aggregate. Same envelope
    parser, same event_parts semantics, same sinks as the streaming path
    (idempotent MERGE makes the two writers cooperating-on-one-table).
    """
    df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    return df.select(
        F.from_json(F.col("value").cast("string"), envelope or _envelope()).alias("e"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )


class EventParts:
    """Column expressions for GDELT 2.0 time semantics (see module docstring)."""

    def __init__(self, raw):
        dateadded = raw["dateadded"]
        # 14 digits or NULL: to_timestamp on a malformed string returns NULL
        # (ANSI off), but guard explicitly so an 8-digit GDELT 1.0 value can
        # never be read as midnight.
        self.event_time = F.when(
            dateadded.rlike("^[0-9]{14}$"),
            F.to_timestamp(dateadded, "yyyyMMddHHmmss"))
        self.occurred_date = F.to_date(raw["sqldate"].cast("string"), "yyyyMMdd")
        self.fractiondate = raw["fractiondate"].cast("double")
        od = self.occurred_date
        self.fractiondate_expected = F.round(
            F.year(od) + ((F.month(od) - 1) * 30 + F.dayofmonth(od)) / F.lit(365.0), 4)
        # True when fractiondate disagrees with sqldate (NULL when either is NULL)
        self.fractiondate_mismatch = (
            F.abs(self.fractiondate - self.fractiondate_expected) > F.lit(0.00015))


def event_parts(raw) -> EventParts:
    """GDELT time semantics in one place. ``raw`` is the envelope struct column.

    ``event_time`` is NULL when ``dateadded`` is not a 14-digit timestamp —
    callers flag those rows, never invent a timestamp.
    """
    return EventParts(raw)


def _split_list(col):
    """'a;b;;c' -> ['a','b','c'] (NULL -> empty array), de-duplicated."""
    return F.array_distinct(F.filter(
        F.split(F.coalesce(col, F.lit("")), ";"), lambda x: x != F.lit("")))


LOCATION_STRUCT = ("struct<type:int, fullname:string, countrycode:string, "
                   "adm1code:string, lat:double, lon:double, featureid:string>")


class GkgParts:
    """Column expressions for one GKG 2.1 article (slim Kafka projection).

    * ``pub_time``  — GKG `date` (YYYYMMDDHHMMSS UTC): the 15-min slot in which
      GDELT processed the article. Event time for every GKG-derived window,
      on the same clock as Events `dateadded`.
    * ``themes`` / ``persons`` / ``organizations`` — V1 lists (already one
      entry per article), split on ';'. Persons/orgs are lower-case names.
    * ``locations`` — V1 `type#fullname#countrycode#adm1#lat#long#featureid`.
    * ``tone`` etc. — V2Tone `tone,positive,negative,polarity,ard,srd,words`.
    """

    def __init__(self, raw):
        d = raw["date"]
        self.pub_time = F.when(d.rlike("^[0-9]{14}$"),
                               F.to_timestamp(d, "yyyyMMddHHmmss"))
        self.themes = _split_list(raw["themes"])
        self.persons = _split_list(raw["persons"])
        self.organizations = _split_list(raw["organizations"])
        tone = F.split(F.coalesce(raw["v2tone"], F.lit("")), ",")
        self.tone = tone.getItem(0).cast("double")
        self.positive = tone.getItem(1).cast("double")
        self.negative = tone.getItem(2).cast("double")
        self.polarity = tone.getItem(3).cast("double")
        self.word_count = tone.getItem(6).cast("int")
        self.locations = F.transform(
            _split_list(raw["locations"]),
            lambda loc: F.struct(
                F.split(loc, "#").getItem(0).cast("int").alias("type"),
                F.split(loc, "#").getItem(1).alias("fullname"),
                F.split(loc, "#").getItem(2).alias("countrycode"),
                F.split(loc, "#").getItem(3).alias("adm1code"),
                F.split(loc, "#").getItem(4).cast("double").alias("lat"),
                F.split(loc, "#").getItem(5).cast("double").alias("lon"),
                F.split(loc, "#").getItem(6).alias("featureid"),
            ))


def gkg_parts(raw) -> GkgParts:
    return GkgParts(raw)


def shutdown(spark: SparkSession, code: int = 0) -> int:
    """Stop Spark and make sure spark-submit actually exits.

    Seen once in W6 (4 concurrent RocksDB-backed queries): spark.stop()
    returned and the Python driver exited, but a lingering non-daemon JVM
    thread kept spark-submit alive at 0% CPU forever — which would hang every
    experiment script waiting on it. After a clean stop, exit the JVM
    explicitly (System.exit runs the remaining shutdown hooks).
    """
    import sys

    jvm = spark.sparkContext._jvm
    spark.stop()
    sys.stdout.flush()
    sys.stderr.flush()
    try:
        jvm.java.lang.System.exit(code)
    except Exception:  # noqa: BLE001 — gateway dies with the JVM
        pass
    os._exit(code)


def checkpoint_state(spark: SparkSession, path: str):
    """(last planned batch, last committed batch) of a streaming checkpoint,
    or (None, None) when it does not exist yet. Works for local and gs://.

    Spark writes ``offsets/<N>`` before running batch N and ``commits/<N>``
    after its sink finished; planned > committed on restart means batch
    ``planned`` is re-executed with the same offsets (at-least-once replay).
    """
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()

    def last(sub):
        p = jvm.org.apache.hadoop.fs.Path(path.rstrip("/") + "/" + sub)
        fs = p.getFileSystem(conf)
        if not fs.exists(p):
            return None
        ids = [int(st.getPath().getName()) for st in fs.listStatus(p)
               if st.getPath().getName().isdigit()]
        return max(ids) if ids else None

    return last("offsets"), last("commits")


def ensure_columns(spark: SparkSession, table: str, cols) -> None:
    """Add columns of ``cols`` missing from an existing Iceberg table.

    Gold/Silver schemas grow append-only (new columns go LAST so positional
    MERGE binding keeps matching the select order); this lets old tables pick
    them up without a rebuild.
    """
    existing = {f.name for f in spark.table(table).schema.fields}
    for name, typ in cols:
        if name not in existing:
            spark.sql("ALTER TABLE {} ADD COLUMN {} {}".format(table, name, typ))


def ddl(table: str, cols, partition=None, ns: str = "silver") -> str:
    body = ",\n  ".join("{} {}".format(c, t) for c, t in cols)
    parts = ["CREATE TABLE IF NOT EXISTS lake.{}.{} (".format(ns, table),
             "  " + body,
             ")",
             "USING iceberg"]
    if partition:
        parts.append("PARTITIONED BY ({})".format(partition))
    parts.append("TBLPROPERTIES ('format-version' = '2')")
    return "\n".join(parts)
