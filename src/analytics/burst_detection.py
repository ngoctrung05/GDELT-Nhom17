#!/usr/bin/env python3
"""
Burst detection vs a historical baseline over the Gold window tables, and the
brief's required function: "which topics increased most strongly in the
latest window relative to historical behavior?".

Subjects scored (one row per window x subject):
  theme / person / organization   from lake.gold.gdelt_window_topic_counts
                                  (GKG article counts; `total` rows = window
                                  article volume)
  country                         from lake.gold.gdelt_window_country_counts
                                  (distinct events; window volume = all
                                  events incl. unlocated)

Score (per granularity g with step d and baseline length B windows):
  share     p  = observed / window_total          (volume-normalized, so the
                                                   daily news cycle and feed
                                                   growth do not look like
                                                   bursts)
  baseline  mu, sigma = mean / std of p over the previous B windows of the
            same granularity, a missing window counting as 0 — but only
            windows in which the SOURCE had data count (n_base), so the
            start of the dataset is not read as "topic absent"
  noise floor  sf = sqrt(max(mu, 1/N) * (1 - mu) / N), N = window_total —
            the binomial sampling error of a share at this volume; stops a
            topic with a flat 0/1 history from scoring z = infinity
  z         = (p - mu) / max(sigma, sf)
  expected  = mu * N     lift = (observed + 1) / (expected + 1)
  burst     = observed >= min_count (5 / 10 / 30 per 15m / 1h / 24h)
              AND n_base >= min_baseline AND z >= 3 AND lift >= 3

Baselines default to 24 h of 15-min windows, 7 days of hourly windows and
28 days of daily windows (min 16 / 12 / 3 baseline windows). Implemented with
RANGE window frames on the window index, so a sparse subject series needs
no zero-filling join.

Modes:
  --all             score every window present in Gold (batch)
  --latest          score only the newest window of each granularity
  --follow          streaming: consume the Gold changelog topic, re-score
                    exactly the windows each micro-batch touched (live
                    alerts within one trigger of the aggregate landing)
  --top N           print the rising-topics answer for the latest window

Sinks: Iceberg lake.gold.gdelt_burst_scores (MERGE, idempotent) + Kafka
gdelt-bursts (keyed upserts -> ClickHouse gdelt.burst_scores).
"""

import argparse
import os
import sys
import time
from datetime import timedelta

from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.metrics import make_progress_listener  # noqa: E402
from common.pipeline import build_spark, ddl, env, remove_path, shutdown  # noqa: E402
from streaming.window_aggregations import emit_to_kafka, merge_to_iceberg  # noqa: E402

# granularity -> (step seconds, baseline windows, min baseline windows)
GRANULARITY = {
    "15m": (900, int(env("BURST_BASELINE_15M", "96")), 16),
    "1h": (3600, int(env("BURST_BASELINE_1H", "168")), 12),
    "24h": (86400, int(env("BURST_BASELINE_24H", "28")), 3),
}
# Minimum observed articles/events for a burst, per granularity. With an
# (almost) empty baseline the noise floor is ~1 article, so z >= 3 alone
# would flag any never-seen subject with 3 articles — measured on
# 2024-01-01..05: ~10% of all scored rows. Scaled by window volume instead.
MIN_COUNT = {"15m": 5, "1h": 10, "24h": 30}

BURST_SCHEMA = [
    ("granularity", "STRING"), ("window_start", "TIMESTAMP"),
    ("window_end", "TIMESTAMP"), ("subject_type", "STRING"), ("subject", "STRING"),
    ("observed", "BIGINT"), ("window_total", "BIGINT"), ("share", "DOUBLE"),
    ("base_mean_share", "DOUBLE"), ("base_std_share", "DOUBLE"),
    ("base_windows", "INT"), ("expected", "DOUBLE"), ("lift", "DOUBLE"),
    ("zscore", "DOUBLE"), ("is_burst", "BOOLEAN"), ("avg_tone", "DOUBLE"),
    ("updated_at", "TIMESTAMP"), ("max_ingest_ts", "TIMESTAMP"),
]
KEY_COLS = ["granularity", "window_start", "subject_type", "subject"]
TABLE = "lake.gold.gdelt_burst_scores"


class Params:
    def __init__(self, args):
        self.suffix = args.table_suffix
        self.min_count = ({g: args.min_count for g in GRANULARITY} if args.min_count
                          else dict(MIN_COUNT))
        self.z = args.z_threshold
        self.lift = args.lift_threshold


def _gold(spark, name, suffix):
    return spark.table("lake.gold.{}{}".format(name, suffix))


def load_inputs(spark, p, gran, lo, hi):
    """(subjects, totals) for one granularity, window_start in [lo, hi]."""
    def rng(df):
        df = df.filter(F.col("granularity") == gran)
        if lo is not None:
            df = df.filter(F.col("window_start") >= F.lit(lo))
        if hi is not None:
            df = df.filter(F.col("window_start") <= F.lit(hi))
        return df

    topics = rng(_gold(spark, "gdelt_window_topic_counts", p.suffix))
    countries = rng(_gold(spark, "gdelt_window_country_counts", p.suffix))
    subjects = (
        topics.filter(F.col("topic_type") != "total").select(
            "window_start", "window_end", F.lit("gkg").alias("source"),
            F.col("topic_type").alias("subject_type"), F.col("topic").alias("subject"),
            F.col("doc_count").alias("observed"), "avg_tone", "max_ingest_ts")
        .unionByName(countries.filter(F.col("country") != "UNK").select(
            "window_start", "window_end", F.lit("events").alias("source"),
            F.lit("country").alias("subject_type"), F.col("country").alias("subject"),
            F.col("distinct_events").alias("observed"), "avg_tone", "max_ingest_ts"))
    )
    totals = (
        topics.filter(F.col("topic_type") == "total").select(
            "window_start", F.lit("gkg").alias("source"),
            F.col("doc_count").alias("window_total"))
        .unionByName(countries.groupBy("window_start").agg(
            F.sum("distinct_events").alias("window_total"))
            .withColumn("source", F.lit("events")))
    )
    return subjects, totals


def score(spark, p, gran, lo=None, hi=None, targets=None):
    """Burst scores for granularity `gran`. `targets` (list of window_start
    datetimes) restricts the OUTPUT windows; inputs extend B windows back."""
    step, base_n, min_base = GRANULARITY[gran]
    min_count = p.min_count[gran]
    if targets:
        lo = min(targets) - timedelta(seconds=step * base_n)
        hi = max(targets)
    subjects, totals = load_inputs(spark, p, gran, lo, hi)
    widx = (F.unix_timestamp("window_start") / F.lit(step)).cast("long")

    wt = Window.partitionBy("source").orderBy("widx").rangeBetween(-base_n, -1)
    totals = (totals.withColumn("widx", widx)
              .withColumn("base_windows", F.count(F.lit(1)).over(wt).cast("int")))

    ws = (Window.partitionBy("source", "subject_type", "subject")
          .orderBy("widx").rangeBetween(-base_n, -1))
    s = (subjects.join(totals.drop("widx"), ["source", "window_start"])
         .withColumn("widx", widx)
         .withColumn("share", F.col("observed") / F.col("window_total"))
         .withColumn("_sum", F.coalesce(F.sum("share").over(ws), F.lit(0.0)))
         .withColumn("_sq", F.coalesce(F.sum(F.col("share") * F.col("share")).over(ws),
                                       F.lit(0.0))))
    n = F.col("base_windows")
    mean = F.when(n > 0, F.col("_sum") / n)
    std = F.sqrt(F.greatest(F.col("_sq") / n - mean * mean, F.lit(0.0)))
    total = F.col("window_total").cast("double")
    floor = F.sqrt(F.greatest(mean, F.lit(1.0) / total)
                   * (F.lit(1.0) - F.least(mean, F.lit(1.0))) / total)
    s = (s.withColumn("base_mean_share", mean)
         .withColumn("base_std_share", F.when(n > 0, std))
         .withColumn("expected", mean * total)
         .withColumn("lift", (F.col("observed") + 1) / (F.coalesce(F.col("expected"), F.lit(0.0)) + 1))
         .withColumn("zscore", (F.col("share") - mean) / F.greatest(std, floor))
         .withColumn("is_burst", F.coalesce(
             (F.col("observed") >= min_count) & (n >= min_base)
             & (F.col("zscore") >= p.z) & (F.col("lift") >= p.lift), F.lit(False)))
         # keep sub-threshold rows down to 3 so dashboards/answers can rank
         # near-misses; is_burst applies the per-granularity minimum
         .filter(F.col("observed") >= F.lit(min(3, min_count)))
         .withColumn("granularity", F.lit(gran)))
    if targets:
        s = s.filter(F.col("window_start").isin([F.lit(t) for t in targets]))
    for c in ("share", "base_mean_share", "base_std_share"):
        s = s.withColumn(c, F.round(c, 8))
    for c in ("expected", "lift", "zscore"):
        s = s.withColumn(c, F.round(c, 4))
    return s.withColumn("updated_at", F.current_timestamp()) \
            .select(*[c for c, _ in BURST_SCHEMA])


def sink(spark, df, args, label):
    t0 = time.time()
    df = df.persist()
    n = merge_to_iceberg(df, TABLE + args.table_suffix, KEY_COLS, spark)
    emit_to_kafka(df, args.burst_topic, args.bootstrap, "burst", KEY_COLS)
    bursts = df.filter("is_burst").count()
    df.unpersist()
    print("[bursts:{}] scored={} bursts={} runtime={:.1f}s".format(
        label, n, bursts, time.time() - t0), flush=True)


def latest_window(spark, args, gran):
    return (spark.table("lake.gold.gdelt_window_topic_counts" + args.table_suffix)
            .filter(F.col("granularity") == gran)
            .agg(F.max("window_start")).collect()[0][0])


def rising(spark, args, gran, n, at=None):
    """The required function: top-N subjects by z-score in the latest
    (or `at`) window of granularity `gran`."""
    t = spark.table(TABLE + args.table_suffix).filter(F.col("granularity") == gran)
    if at is None:
        at = t.agg(F.max("window_start")).collect()[0][0]
    if at is None:
        print("[rising] no scores for {} yet".format(gran))
        return
    types = [x for x in args.types.split(",") if x]
    rows = (t.filter((F.col("window_start") == F.lit(at))
                     & F.col("subject_type").isin(types))
            .orderBy(F.col("zscore").desc_nulls_last()).limit(n).collect())
    print("\n=== Rising topics — {} window starting {} UTC ===".format(gran, at))
    print("{:<13} {:<45} {:>8} {:>9} {:>7} {:>7} {:>5}".format(
        "type", "subject", "observed", "expected", "lift", "z", "burst"))
    for r in rows:
        print("{:<13} {:<45} {:>8} {:>9.1f} {:>7.2f} {:>7.2f} {:>5}".format(
            r["subject_type"], r["subject"][:45], r["observed"], r["expected"] or 0.0,
            r["lift"] or 0.0, r["zscore"] or 0.0, "YES" if r["is_burst"] else ""))


def main() -> int:
    ap = argparse.ArgumentParser(description="Burst detection over Gold windows")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--all", action="store_true", help="score every window")
    mode.add_argument("--latest", action="store_true",
                      help="score the newest window per granularity (default)")
    mode.add_argument("--follow", action="store_true",
                      help="stream the Gold changelog and re-score touched windows")
    ap.add_argument("--granularities", default="15m,1h,24h")
    ap.add_argument("--top", type=int, default=0, help="print top-N rising subjects")
    ap.add_argument("--types", default="theme,person,organization,country",
                    help="subject types shown by --top")
    ap.add_argument("--min-count", type=int, default=int(env("BURST_MIN_COUNT", "0")),
                    help="override the per-granularity minimum (5/10/30); 0 = defaults")
    ap.add_argument("--z-threshold", type=float, default=float(env("BURST_Z", "3.0")))
    ap.add_argument("--lift-threshold", type=float, default=float(env("BURST_LIFT", "3.0")))
    ap.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "kafka:29092"))
    ap.add_argument("--gold-topic", default=env("GOLD_TOPIC", "gdelt-aggregates-gold"))
    ap.add_argument("--burst-topic", default=env("BURST_TOPIC", "gdelt-bursts"))
    ap.add_argument("--table-suffix", default=env("GOLD_TABLE_SUFFIX", ""))
    ap.add_argument("--checkpoint", default=env(
        "BURST_CHECKPOINT", "/opt/spark/checkpoints/bursts"))
    ap.add_argument("--interval", type=int, default=60)
    ap.add_argument("--reset", action="store_true",
                    help="drop the burst table and the --follow checkpoint first")
    args = ap.parse_args()

    grans = [g for g in args.granularities.split(",") if g]
    p = Params(args)
    spark = build_spark("gdelt-burst-detection")
    spark.sparkContext.setLogLevel("WARN")
    if args.reset:
        for t in (TABLE + args.table_suffix, TABLE + args.table_suffix + "_batch"):
            spark.sql("DROP TABLE IF EXISTS {} PURGE".format(t))
        remove_path(spark, args.checkpoint)
    spark.sql(ddl("gdelt_burst_scores" + args.table_suffix, BURST_SCHEMA,
                  partition="days(window_start)", ns="gold"))

    if args.follow:
        spark.streams.addListener(make_progress_listener("gdelt-bursts"))
        changelog = (spark.readStream.format("kafka")
                     .option("kafka.bootstrap.servers", args.bootstrap)
                     .option("subscribe", args.gold_topic)
                     .option("startingOffsets", "latest")
                     .option("failOnDataLoss", "false").load()
                     .select(F.from_json(
                         F.col("value").cast("string"),
                         "record_type string, granularity string, window_start string")
                         .alias("r"))
                     .filter(F.col("r.record_type").isin("topic", "country"))
                     .select("r.granularity",
                             F.to_timestamp("r.window_start").alias("window_start")))

        def foreach(batch, batch_id):
            touched = batch.distinct().collect()
            for g in grans:
                targets = sorted({r["window_start"] for r in touched
                                  if r["granularity"] == g and r["window_start"]})
                if targets:
                    sink(spark, score(spark, p, g, targets=targets), args,
                         "{}#{}".format(g, batch_id))

        q = (changelog.writeStream.foreachBatch(foreach)
             .option("checkpointLocation", args.checkpoint)
             .queryName("gdelt-bursts")
             .trigger(processingTime="{} seconds".format(args.interval)).start())
        q.awaitTermination()
        return shutdown(spark, 1 if q.exception() else 0)

    for g in grans:
        if args.all:
            sink(spark, score(spark, p, g), args, g + ":all")
        else:
            at = latest_window(spark, args, g)
            if at is not None:
                sink(spark, score(spark, p, g, targets=[at]), args, g + ":latest")
    if args.top:
        for g in grans:
            rising(spark, args, g, args.top)
    return shutdown(spark, 0)


if __name__ == "__main__":
    sys.exit(main())
