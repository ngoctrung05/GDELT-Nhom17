#!/usr/bin/env python3
"""
W6 analytics validation (Spark, prints a Markdown section to stdout).

  1. Topic Gold <-> GKG Silver reconciliation, per granularity:
       sum(doc_count | topic_type='total')   == distinct articles in Silver
       sum(doc_count | topic_type=theme/person/organization)
                                             == sum(size(array)) in Silver
     (articles are de-duplicated before the explode, and the V1 lists are one
     entry per article, so both must hold exactly)
  2. Geo Gold <-> Events Silver: sum(event_count) over cells == Silver events
     with valid, non-(0,0) action coordinates
  3. Burst scores: row/burst counts per granularity and subject type, and an
     INDEPENDENT recomputation of the top-scored row's baseline (pure Python
     over the Gold input rows) — the Spark RANGE-frame result must match
  4. The required function's answer: top rising subjects in the latest
     window of each granularity
"""

import math
import os
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from analytics.burst_detection import GRANULARITY  # noqa: E402
from common.pipeline import build_spark  # noqa: E402

GRANS = ("15m", "1h", "24h")
GOLD = "lake.gold."


def md_table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def fmt(v):
    return "{:,}".format(int(v)) if v is not None else "n/a"


def ok(flag):
    return "OK" if flag else "MISMATCH"


def topic_section(spark):
    s = spark.table("lake.silver.gdelt_gkg").filter(F.col("pub_time").isNotNull())
    truth = s.agg(F.count_distinct("gkgrecordid").alias("docs"),
                  F.sum(F.size("themes")).alias("theme"),
                  F.sum(F.size("persons")).alias("person"),
                  F.sum(F.size("organizations")).alias("organization")).collect()[0]
    t = spark.table(GOLD + "gdelt_window_topic_counts")
    rows = []
    for g in GRANS:
        agg = {r["topic_type"]: (r["n"], r["w"]) for r in t.filter(F.col("granularity") == g)
               .groupBy("topic_type").agg(F.sum("doc_count").alias("n"),
                                          F.countDistinct("window_start").alias("w"))
               .collect()}
        cells = []
        good = True
        for typ, want in (("total", truth["docs"]), ("theme", truth["theme"]),
                          ("person", truth["person"]), ("organization", truth["organization"])):
            got = agg.get(typ, (0, 0))[0]
            good &= int(got or 0) == int(want or 0)
            cells.append(fmt(got))
        rows.append([g, fmt(agg.get("total", (0, 0))[1])] + cells + [ok(good)])
    parts = ["### Topic Gold ↔ GKG Silver reconciliation", "",
             "Silver truth: {} articles; {} theme, {} person, {} organization "
             "assignments.".format(fmt(truth["docs"]), fmt(truth["theme"]),
                                   fmt(truth["person"]), fmt(truth["organization"])), "",
             md_table(["Granularity", "Windows", "Σ total", "Σ theme", "Σ person",
                       "Σ organization", "Check"], rows)]
    top_g = (t.filter("granularity = '24h' AND topic_type = 'theme'")
             .groupBy("topic").agg(F.sum("doc_count").alias("n"))
             .orderBy(F.desc("n"), "topic").limit(5).collect())
    top_s = (s.select(F.explode("themes").alias("topic")).groupBy("topic").count()
             .orderBy(F.desc("count"), "topic").limit(5).collect())
    parts += [md_table(["Rank", "Gold top themes (24h summed)", "Silver top themes"],
                       [(i + 1, "{} ({:,})".format(a["topic"], a["n"]),
                         "{} ({:,})".format(b["topic"], b["count"]))
                        for i, (a, b) in enumerate(zip(top_g, top_s))])]
    return parts


def geo_section(spark):
    ev = spark.table("lake.silver.gdelt_events")
    truth = ev.filter(F.col("event_time").isNotNull()
                      & F.col("actiongeo_lat").between(-90, 90)
                      & F.col("actiongeo_long").between(-180, 180)
                      & ~((F.col("actiongeo_lat") == 0) & (F.col("actiongeo_long") == 0))
                      ).count()
    total = ev.count()
    t = spark.table(GOLD + "gdelt_window_geo_cells")
    rows = []
    for g in GRANS:
        r = t.filter(F.col("granularity") == g).agg(
            F.sum("event_count").alias("n"), F.count("*").alias("cells")).collect()[0]
        rows.append((g, fmt(r["cells"]), fmt(r["n"]), ok(int(r["n"] or 0) == truth)))
    return ["### Geo cells ↔ Events Silver", "",
            "{} of {} Silver events ({:.1f}%) carry usable action coordinates.".format(
                fmt(truth), fmt(total), 100.0 * truth / max(total, 1)), "",
            md_table(["Granularity", "Cell-windows", "Σ event_count", "Check"], rows)]


def recompute(spark, row):
    """Independent baseline for one burst row: plain Python over Gold rows."""
    g, typ, subj = row["granularity"], row["subject_type"], row["subject"]
    step, base_n, _ = GRANULARITY[g]
    w = row["window_start"]
    lo = w - timedelta(seconds=step * base_n)
    if typ == "country":
        src = spark.table(GOLD + "gdelt_window_country_counts").filter(
            (F.col("granularity") == g) & (F.col("window_start") >= lo)
            & (F.col("window_start") < w))
        totals = {r[0]: r[1] for r in src.groupBy("window_start")
                  .agg(F.sum("distinct_events")).collect()}
        obs = {r[0]: r[1] for r in src.filter(F.col("country") == subj)
               .select("window_start", "distinct_events").collect()}
    else:
        src = spark.table(GOLD + "gdelt_window_topic_counts").filter(
            (F.col("granularity") == g) & (F.col("window_start") >= lo)
            & (F.col("window_start") < w))
        totals = {r[0]: r[1] for r in src.filter("topic_type = 'total'")
                  .select("window_start", "doc_count").collect()}
        obs = {r[0]: r[1] for r in src.filter((F.col("topic_type") == typ)
                                              & (F.col("topic") == subj))
               .select("window_start", "doc_count").collect()}
    shares = [obs.get(ws, 0) / tot for ws, tot in totals.items()]
    n = len(shares)
    mean = sum(shares) / n if n else float("nan")
    std = math.sqrt(max(sum(x * x for x in shares) / n - mean * mean, 0.0)) if n else float("nan")
    N = row["window_total"]
    floor = math.sqrt(max(mean, 1.0 / N) * (1 - min(mean, 1.0)) / N)
    z = (row["share"] - mean) / max(std, floor)
    return n, mean, z


def burst_section(spark):
    b = spark.table(GOLD + "gdelt_burst_scores")
    rows = (b.groupBy("granularity", "subject_type")
            .agg(F.count("*").alias("scored"), F.sum(F.col("is_burst").cast("int")).alias("bursts"),
                 F.countDistinct("window_start").alias("windows"))
            .orderBy("granularity", "subject_type").collect())
    parts = ["### Burst scores (`lake.gold.gdelt_burst_scores`)", "",
             md_table(["Granularity", "Subject type", "Windows", "Scored rows", "Bursts"],
                      [(r["granularity"], r["subject_type"], fmt(r["windows"]),
                        fmt(r["scored"]), fmt(r["bursts"])) for r in rows])]
    checks = []
    for g in GRANS:
        top = (b.filter((F.col("granularity") == g) & F.col("zscore").isNotNull())
               .orderBy(F.desc("zscore")).limit(1).collect())
        if not top:
            continue
        r = top[0]
        n, mean, z = recompute(spark, r)
        same = (n == r["base_windows"] and abs(mean - (r["base_mean_share"] or 0)) < 1e-6
                and abs(z - r["zscore"]) < 1e-3)
        checks.append((g, "{} `{}` @ {}".format(r["subject_type"], r["subject"], r["window_start"]),
                       "{} / {:.6f} / {:.3f}".format(r["base_windows"], r["base_mean_share"] or 0,
                                                     r["zscore"]),
                       "{} / {:.6f} / {:.3f}".format(n, mean, z), ok(same)))
    parts += ["Independent recomputation of the top-z row per granularity "
              "(base windows / baseline mean share / z):", "",
              md_table(["Granularity", "Row", "Spark (RANGE frames)", "Python recompute",
                        "Check"], checks)]
    return parts


def rising_section(spark, n=10):
    b = spark.table(GOLD + "gdelt_burst_scores")
    parts = ["### Required function — which topics increased most strongly?", "",
             "`SELECT * FROM gdelt.rising_topics(granularity='1h', n=20)` on ClickHouse, "
             "or `./scripts/run_bursts.sh --latest --top 20` on the lake. Latest window "
             "of each granularity in the dataset:", ""]
    for g in GRANS:
        latest = b.filter(F.col("granularity") == g).agg(F.max("window_start")).collect()[0][0]
        if latest is None:
            continue
        rows = (b.filter((F.col("granularity") == g) & (F.col("window_start") == latest))
                .orderBy(F.desc_nulls_last("zscore")).limit(n).collect())
        parts += ["**{} window starting {} UTC**".format(g, latest), "",
                  md_table(["#", "Type", "Subject", "Observed", "Expected", "Lift", "z", "Burst"],
                           [(i + 1, r["subject_type"], r["subject"], r["observed"],
                             "{:.1f}".format(r["expected"] or 0), "{:.2f}".format(r["lift"] or 0),
                             "{:.2f}".format(r["zscore"] or 0), "yes" if r["is_burst"] else "")
                            for i, r in enumerate(rows)])]
    return parts


def main() -> int:
    spark = build_spark("gdelt-w6-validation")
    spark.sparkContext.setLogLevel("ERROR")
    parts = ["<!-- Generated by src/analytics/validate_w6.py at {} -->".format(
        datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")), ""]
    for fn in (topic_section, geo_section, burst_section, rising_section):
        parts += fn(spark) + [""]
    print("\n".join(parts))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
