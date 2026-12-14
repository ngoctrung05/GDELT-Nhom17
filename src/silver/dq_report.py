#!/usr/bin/env python3
"""
Data-quality report for the GDELT Silver Iceberg tables.

Runs ad-hoc validation queries over lake.silver.gdelt_events (the "validate
via ad-hoc queries" W4 task, productized) and emits a Markdown section:
row/duplication stats, timestamp validity, country-code findings, CAMEO
category distribution, null-rate table, top DQ flags, job-run metrics, and
the full documented schema (DESCRIBE output).

Writes only the Silver section; scripts/run_dq_report.sh merges it with the
raw-zone inventory into docs/data_quality_report.md.
"""

import argparse
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.pipeline import build_spark  # noqa: E402

TABLE = "lake.silver.gdelt_events"

KEY_NULL_COLS = [
    "globaleventid", "event_time", "ingest_date", "sourceurl",
    "eventcode", "actiongeo_countrycode", "actor1countrycode",
    "goldsteinscale", "avgtone", "nummentions", "numarticles",
]


def md_table(headers, rows) -> str:
    out = ["| " + " | ".join(headers) + " |",
           "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(out) + "\n"


def fmt_int(v):
    return "{:,}".format(v) if v is not None else "n/a"


def scalar(spark, sql):
    return spark.sql(sql).collect()[0][0]


def section(spark) -> str:
    parts = ["## Silver layer — `lake.silver.gdelt_events`", ""]

    total = scalar(spark, "SELECT count(*) FROM {}".format(TABLE))
    unique = scalar(spark, "SELECT count(DISTINCT globaleventid, event_date) FROM {}".format(TABLE))
    valid = scalar(spark, "SELECT count(*) FROM {} WHERE is_valid".format(TABLE))
    tmin = scalar(spark, "SELECT min(event_time) FROM {}".format(TABLE))
    tmax = scalar(spark, "SELECT max(event_time) FROM {}".format(TABLE))
    parts += [
        "### Row counts and identity",
        "",
        "| Metric | Value |",
        "|---|---|",
        "| Rows (Silver) | {} |".format(fmt_int(total)),
        "| Distinct (globaleventid, event_date) | {} |".format(fmt_int(unique)),
        "| Duplicate key rows | {} |".format(fmt_int(total - unique)),
        "| Fully valid rows (`is_valid`) | {} ({:.1f}%) |".format(
            fmt_int(valid), 100.0 * valid / total if total else 0),
        "| Event time range (UTC) | {} → {} |".format(tmin, tmax),
        "",
        "Deduplication contract: `MERGE INTO` on `(globaleventid, event_date)` makes the "
        "Silver build idempotent — re-ingesting the same GDELT day to Kafka and re-running "
        "the builder leaves Silver unchanged. A non-zero duplicate count indicates a bug "
        "or an out-of-contract write.",
        "",
    ]

    parts += ["### Validation rules (dq_flags)", "",
              "Rows are flagged, never dropped. Flag totals:", ""]
    rows = [(r["flag"], fmt_int(r["n"])) for r in spark.sql(
        "SELECT flag, count(*) AS n FROM ("
        "  SELECT explode(dq_flags) AS flag FROM {}"
        ") GROUP BY flag ORDER BY n DESC".format(TABLE)).collect()]
    if rows:
        parts.append(md_table(["Flag", "Rows"], rows))
    else:
        parts.append("_No rows flagged._\n")

    parts += ["#### Timestamp checks", ""]
    parts.append(md_table(["Check", "Rows"], [
        ("event_time unparseable (`missing_event_time`)", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'missing_event_time')".format(TABLE)))),
        ("sqldate invalid", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'invalid_sqldate')".format(TABLE)))),
        ("fractiondate != GDELT decimal-year of sqldate", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'fractiondate_mismatch')".format(TABLE)))),
        ("sqldate after dateadded (future event date)", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'occurred_after_dateadded')".format(TABLE)))),
        ("Distinct publication dates (event_date)", fmt_int(scalar(spark,
            "SELECT count(DISTINCT event_date) FROM {}".format(TABLE)))),
        ("Distinct 15-min publication slots", fmt_int(scalar(spark,
            "SELECT count(DISTINCT event_time) FROM {}".format(TABLE)))),
        ("Distinct occurred dates (sqldate)", fmt_int(scalar(spark,
            "SELECT count(DISTINCT occurred_date) FROM {}".format(TABLE)))),
    ]))
    parts.append("`event_time` = GDELT 2.0 `dateadded` (UTC 15-minute publication slot); "
                 "`occurred_date` = `sqldate` (day the event happened, often earlier when old "
                 "events are re-reported). `fractiondate` is GDELT's decimal-year "
                 "approximation `year + ((month-1)*30 + day)/365` of `sqldate`, cross-checked "
                 "row by row. The Silver table stores UTC timestamps.\n")

    lag = spark.sql(
        "SELECT CASE WHEN d <= 0 THEN '0 (same day)' WHEN d = 1 THEN '1 day' "
        "WHEN d <= 7 THEN '2-7 days' WHEN d <= 31 THEN '8-31 days' "
        "WHEN d <= 365 THEN '32-365 days' ELSE '> 1 year' END AS lag, count(*) AS n, "
        "min(d) AS ord FROM (SELECT datediff(event_date, occurred_date) AS d FROM {} "
        "WHERE occurred_date IS NOT NULL AND event_date IS NOT NULL) "
        "GROUP BY 1 ORDER BY ord".format(TABLE)).collect()
    parts += ["Reporting lag (publication date − occurred date):", ""]
    parts.append(md_table(["Lag", "Rows"], [(r["lag"], fmt_int(r["n"])) for r in lag]))

    parts += ["#### Country-code checks", ""]
    parts.append(md_table(["Check", "Rows"], [
        ("actor1countrycode not ISO alpha-3 (invalid)", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'invalid_actor1countrycode')".format(TABLE)))),
        ("actor1countrycode not in allow-list (unknown)", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'unknown_actor1countrycode')".format(TABLE)))),
        ("actiongeo_countrycode invalid format", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'invalid_actiongeo_countrycode')".format(TABLE)))),
        ("actiongeo_countrycode unknown", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE array_contains(dq_flags,'unknown_actiongeo_countrycode')".format(TABLE)))),
        ("out-of-range coordinates", fmt_int(scalar(spark,
            "SELECT count(*) FROM {} WHERE size(filter(dq_flags, x -> x LIKE 'invalid_%_coordinates')) > 0".format(TABLE)))),
    ]))

    def top_unknown(colname, flag):
        rows = spark.sql(
            "SELECT {c} AS code, count(*) AS n FROM {t} "
            "WHERE array_contains(dq_flags,'{f}') GROUP BY {c} ORDER BY n DESC LIMIT 10"
            .format(c=colname, t=TABLE, f=flag)).collect()
        return [(r["code"], fmt_int(r["n"])) for r in rows]

    ua = top_unknown("actor1countrycode", "unknown_actor1countrycode")
    if ua:
        parts += ["Top unknown actor country codes (candidates for the ISO alpha-3 allow-list):", ""]
        parts.append(md_table(["Code", "Rows"], ua))
    ug = top_unknown("actiongeo_countrycode", "unknown_actiongeo_countrycode")
    if ug:
        parts += ["Top unknown geo country codes (candidates for the FIPS alpha-2 allow-list):", ""]
        parts.append(md_table(["Code", "Rows"], ug))

    parts += ["### Content sanity", "",
              "Event-category distribution (CAMEO root codes):", ""]
    rows = spark.sql(
        "SELECT eventrootcode, max(cameo_root_label) AS label, count(*) AS n, "
        "round(100.0*count(*)/{t}, 1) AS pct, round(avg(avgtone), 2) AS avg_tone "
        "FROM {tb} GROUP BY eventrootcode ORDER BY n DESC".format(
            t=total if total else 1, tb=TABLE)).collect()
    parts.append(md_table(["Root", "CAMEO category", "Rows", "%", "Avg tone"],
                          [(r["eventrootcode"], r["label"], fmt_int(r["n"]),
                            "{}%".format(r["pct"]), r["avg_tone"]) for r in rows]))

    parts += ["Top 10 action-geography countries:", ""]
    rows = spark.sql(
        "SELECT actiongeo_countrycode AS code, count(*) AS n FROM {t} "
        "WHERE actiongeo_countrycode IS NOT NULL "
        "GROUP BY actiongeo_countrycode ORDER BY n DESC LIMIT 10".format(t=TABLE)).collect()
    parts.append(md_table(["Code", "Rows"], [(r["code"], fmt_int(r["n"])) for r in rows]))

    cols = []
    for c in KEY_NULL_COLS:
        cols.append("round(100.0*sum(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END)/{d}, 2) AS `{c}`"
                    .format(c=c, d=total if total else 1))
    null_row = spark.sql("SELECT {} FROM {}".format(", ".join(cols), TABLE)).collect()[0]
    parts += ["### Null rates — key columns", ""]
    parts.append(md_table(["Column", "Null %"],
                          [(c, "{}%".format(null_row[c])) for c in KEY_NULL_COLS]))

    parts += ["### Daily volume by publication date (`event_date` = date of `dateadded`)", ""]
    rows = spark.sql(
        "SELECT event_date, count(*) AS n, sum(CASE WHEN is_valid THEN 0 ELSE 1 END) AS flagged "
        "FROM {} GROUP BY event_date ORDER BY event_date".format(TABLE)).collect()
    parts.append(md_table(["Publication date", "Rows", "Flagged"],
                          [(str(r["event_date"]), fmt_int(r["n"]), fmt_int(r["flagged"])) for r in rows]))

    parts += ["### Silver build runs (lake.silver.gdelt_job_runs)", ""]
    rows = spark.sql(
        "SELECT run_ts, batch_id, rows_received, rows_unparsed, rows_deduplicated, "
        "rows_new, rows_already_present, runtime_seconds FROM lake.silver.gdelt_job_runs "
        "ORDER BY run_ts, batch_id LIMIT 50").collect()
    parts.append(md_table(
        ["Run ts (UTC)", "Batch", "Received", "Unparsed", "Deduped", "New", "Already present", "s"],
        [(str(r["run_ts"]), r["batch_id"], fmt_int(r["rows_received"]),
          fmt_int(r["rows_unparsed"]), fmt_int(r["rows_deduplicated"]),
          fmt_int(r["rows_new"]), fmt_int(r["rows_already_present"]),
          r["runtime_seconds"]) for r in rows]))

    parts += ["### Schema", "",
              "`DESCRIBE TABLE lake.silver.gdelt_events` — types as registered in the "
              "Iceberg catalog (`event_date` is derived from `event_time`; the `dq_flags`/"
              "`is_valid` pair carries row-level validation; the last block is lineage):", ""]
    rows = spark.sql("DESCRIBE TABLE {}".format(TABLE)).collect()
    parts.append(md_table(["Column", "Type"],
                          [(r["col_name"], r["data_type"]) for r in rows
                           if r["col_name"] and not r["col_name"].startswith("#")]))

    return "\n".join(parts)


GKG_TABLE = "lake.silver.gdelt_gkg"


def gkg_section(spark) -> str:
    """GKG Silver (one row per article) — identity, flags, content profile."""
    try:
        total = scalar(spark, "SELECT count(*) FROM {}".format(GKG_TABLE))
    except Exception:  # table not built yet
        return ("## Silver layer — `{}`\n\n_Not built yet — run "
                "`scripts/build_gkg_silver.sh`._\n".format(GKG_TABLE))
    parts = ["## Silver layer — `{}`".format(GKG_TABLE), ""]
    r = spark.sql("""
        SELECT count(DISTINCT gkgrecordid) uniq, sum(cast(is_valid AS int)) valid,
               min(pub_time) tmin, max(pub_time) tmax,
               count(DISTINCT source_file) slots, count(DISTINCT source_name) sources,
               avg(n_themes) th, avg(n_persons) pe, avg(n_organizations) org,
               avg(n_locations) loc, avg(tone) tone
        FROM {}""".format(GKG_TABLE)).collect()[0]
    parts += [md_table(["Metric", "Value"], [
        ("Articles", fmt_int(total)),
        ("Distinct gkgrecordid", fmt_int(r["uniq"])),
        ("Duplicate rows", fmt_int(total - r["uniq"])),
        ("Valid (no hard flag)", "{} ({:.2f}%)".format(
            fmt_int(r["valid"]), 100.0 * (r["valid"] or 0) / max(total, 1))),
        ("pub_time range (UTC)", "{} → {}".format(r["tmin"], r["tmax"])),
        ("Distinct 15-min source files", fmt_int(r["slots"])),
        ("Distinct news sources", fmt_int(r["sources"])),
        ("Avg themes / persons / orgs / locations per article",
         "{:.1f} / {:.1f} / {:.1f} / {:.1f}".format(r["th"] or 0, r["pe"] or 0,
                                                     r["org"] or 0, r["loc"] or 0)),
        ("Avg tone", "{:.3f}".format(r["tone"] or 0)),
    ])]
    flags = spark.sql("""SELECT f, count(*) n FROM (SELECT explode(dq_flags) f FROM {})
                         GROUP BY f ORDER BY n DESC""".format(GKG_TABLE)).collect()
    parts += ["### GKG validation flags", "",
              "Hard flags make `is_valid=false`: `missing_pub_time`, `pub_time_not_slot`, "
              "`out_of_range_tone`, `missing_document_url`. `no_themes` is informational.", ""]
    parts += [md_table(["Flag", "Rows"], [(x["f"], fmt_int(x["n"])) for x in flags])
              if flags else "_No flags raised._\n"]
    for col, label in (("themes", "Top themes"), ("persons", "Top persons"),
                       ("organizations", "Top organizations")):
        rows = spark.sql("""SELECT t, count(*) n FROM (SELECT explode({c}) t FROM {tb})
                            GROUP BY t ORDER BY n DESC LIMIT 10""".format(
            c=col, tb=GKG_TABLE)).collect()
        parts += ["### {} (articles)".format(label), "",
                  md_table([col[:-1].capitalize(), "Articles"],
                           [(x["t"], fmt_int(x["n"])) for x in rows])]
    daily = spark.sql("""SELECT pub_date, count(*) n FROM {} GROUP BY 1 ORDER BY 1""".format(
        GKG_TABLE)).collect()
    parts += ["### Daily article volume", "",
              md_table(["pub_date", "Articles"], [(x[0], fmt_int(x[1])) for x in daily])]
    return "\n".join(parts)


def main() -> int:
    ap = argparse.ArgumentParser(description="Silver data-quality report generator")
    ap.add_argument("--out", required=True, help="Output markdown path (inside /workspace)")
    args = ap.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        body = section(spark) + "\n\n" + gkg_section(spark)
    finally:
        spark.stop()

    header = ("<!-- Generated by src/silver/dq_report.py at {} — regenerate with "
              "scripts/run_dq_report.sh -->\n").format(
        datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))
    # No status prints here: run_dq_report.sh captures the container's stdout
    # as the report file, and spark-submit routes the app's stdout AND stderr
    # through it (JVM logs go to the real stderr).
    with open(args.out, "w") as f:
        f.write(header + "\n" + body + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
