#!/usr/bin/env python3
"""Generate docker/grafana/dashboards/gdelt.json (provisioned Grafana dashboard).

The dashboard is code: edit the panel list here and re-run
  python3 docker/grafana/build_dashboard.py
rather than hand-editing the JSON. Panels read the ClickHouse serving tables
(datasource uid `clickhouse`, provisioned from
provisioning/datasources/clickhouse.yaml).

Two time domains:
  * analytics panels filter on EVENT time (window_start) with the dashboard
    time picker — defaults to the dev dataset (2024-01-01..09); move it for
    live/replayed data;
  * pipeline panels (latency, throughput, lag) are about WALL-clock arrival
    and use a relative per-panel override (last 3 h) regardless of the picker.
"""

import json
from pathlib import Path

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
TS, TABLE = 0, 1  # plugin Format enum: TIME_SERIES=0, TABLE=1
G = "granularity = '${granularity}'"
OPS_RANGE = "3h"

_id = [0]


def nid():
    _id[0] += 1
    return _id[0]


def target(sql, fmt=TABLE):
    return {"refId": "A", "datasource": DS, "editorType": "sql", "format": fmt,
            "queryType": "timeseries" if fmt == TS else "table",
            "rawSql": " ".join(sql.split())}


def panel(kind, title, sql, x, y, w, h, fmt=TABLE, desc="", **extra):
    p = {"id": nid(), "type": kind, "title": title, "description": desc,
         "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [target(sql, fmt)],
         "fieldConfig": {"defaults": {}, "overrides": []}, "options": {}}
    p.update(extra)
    return p


def stat(title, sql, x, y, w, unit="short", desc="", **extra):
    p = panel("stat", title, sql, x, y, w, 4, TABLE, desc, **extra)
    p["fieldConfig"]["defaults"]["unit"] = unit
    p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "values": False},
                    "colorMode": "value", "graphMode": "none", "textMode": "value"}
    return p


def timeseries(title, sql, x, y, w, h, unit="short", desc="", stack=False, **extra):
    p = panel("timeseries", title, sql, x, y, w, h, TS, desc, **extra)
    p["fieldConfig"]["defaults"] = {
        "unit": unit,
        "custom": {"drawStyle": "line", "lineWidth": 1, "fillOpacity": 10,
                   "showPoints": "never",
                   "stacking": {"mode": "normal" if stack else "none"}}}
    p["options"] = {"legend": {"displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "desc"}}
    return p


def ops(p):
    """Pipeline panel: wall-clock domain, independent of the event-time picker."""
    p["timeFrom"] = OPS_RANGE
    p["hideTimeOverride"] = False
    return p


TOP_COUNTRIES = """
  SELECT country FROM gdelt.gold_country_agg FINAL
  WHERE {g} AND $__timeFilter(window_start) AND country != 'UNK'
  GROUP BY country ORDER BY sum(distinct_events) DESC LIMIT 8""".format(g=G)

# Generic GKG taxonomies (function/ethnicity/language lists) dominate raw
# counts without telling a story; trends panel hides them (scores keep them).
GENERIC = ("NOT startsWith(topic, 'TAX_FNCACT') AND NOT startsWith(topic, 'TAX_ETHNICITY') "
           "AND NOT startsWith(topic, 'TAX_WORLDLANGUAGES') AND NOT startsWith(topic, 'CRISISLEX_CRISISLEXREC') "
           "AND topic NOT IN ('GENERAL_GOVERNMENT', 'EPU_POLICY', 'LEADER', 'USPEC_POLITICS_GENERAL1', "
           "'MEDIA_MSM', 'TAX_POLITICAL_PARTY', 'SOC_POINTSOFINTEREST', 'UNGP_FORESTS_RIVERS_OCEANS')")

LATEST_BURST_WINDOW = """
  (SELECT max(window_start) FROM gdelt.burst_scores
   WHERE {g} AND $__timeFilter(window_start))""".format(g=G)

panels = [
    # --- row 0: headline numbers -------------------------------------------
    stat("Events (distinct)", """
        SELECT sum(distinct_events) FROM gdelt.gold_country_agg FINAL
        WHERE {g} AND $__timeFilter(window_start)""".format(g=G), 0, 0, 4,
         desc="GDELT 2.0 Events in the selected event-time range (exact distinct)."),
    stat("News articles (GKG)", """
        SELECT sum(doc_count) FROM gdelt.gold_topic_agg FINAL
        WHERE {g} AND topic_type = 'total' AND $__timeFilter(window_start)""".format(g=G),
         4, 0, 4),
    stat("Bursts in latest window", """
        SELECT count() FROM gdelt.burst_scores FINAL
        WHERE {g} AND is_burst AND window_start = {lw}""".format(g=G, lw=LATEST_BURST_WINDOW),
         8, 0, 4, desc="Subjects flagged is_burst in the newest scored window of the range."),
    stat("Latest window (UTC)", """
        SELECT toUnixTimestamp(max(window_start)) * 1000 FROM gdelt.gold_country_agg
        WHERE {g} AND $__timeFilter(window_start)""".format(g=G), 12, 0, 4, unit="dateTimeAsIso"),
    ops(stat("End-to-end latency p50 (last 3 h)", """
        SELECT quantile(0.5)(end_to_end_s) FROM gdelt.pipeline_latency_batches
        WHERE $__timeFilter(inserted_at)""", 16, 0, 4, unit="s",
             desc="Newest Kafka publish (max_ingest_ts) in a micro-batch -> its ClickHouse "
                  "arrival; one sample per batch and aggregate type.")),
    ops(stat("End-to-end latency p95 (last 3 h)", """
        SELECT quantile(0.95)(end_to_end_s) FROM gdelt.pipeline_latency_batches
        WHERE $__timeFilter(inserted_at)""", 20, 0, 4, unit="s")),

    # --- row 1: counts by country/time + category distribution -------------
    timeseries("Event counts by country (top 8, ${granularity} windows)", """
        SELECT window_start AS time, country, sum(distinct_events) AS events
        FROM gdelt.gold_country_agg FINAL
        WHERE {g} AND $__timeFilter(window_start) AND country IN ({top})
        GROUP BY time, country ORDER BY time""".format(g=G, top=TOP_COUNTRIES),
               0, 4, 16, 9),
    panel("piechart", "Event-category distribution (CAMEO root)", """
        SELECT coalesce(cameo_label, eventrootcode) AS category, sum(event_count) AS events
        FROM gdelt.gold_category_agg FINAL
        WHERE {g} AND $__timeFilter(window_start)
        GROUP BY category ORDER BY events DESC""".format(g=G), 16, 4, 8, 9,
          options={"reduceOptions": {"values": True, "calcs": ["lastNotNull"]},
                   "pieType": "donut", "legend": {"displayMode": "table",
                                                  "placement": "right", "values": ["percent"]}}),

    # --- row 2: rising topics + map ------------------------------------------
    panel("table", "Rising topics — latest ${granularity} window vs historical baseline", """
        SELECT subject_type AS type, subject, observed, round(expected, 1) AS expected,
               round(lift, 2) AS lift, round(zscore, 2) AS z, is_burst AS burst, window_start
        FROM gdelt.burst_scores FINAL
        WHERE {g} AND window_start = {lw} AND subject_type IN (${{subject_type:singlequote}})
        ORDER BY zscore DESC LIMIT 25""".format(g=G, lw=LATEST_BURST_WINDOW), 0, 13, 12, 11,
          desc="The required function: subjects whose share of coverage rose most strongly "
               "in the latest window relative to their own baseline (z of volume-normalized "
               "share; burst = z>=3, lift>=3, observed>=5/10/30 for 15m/1h/24h).",
          options={"showHeader": True, "cellHeight": "sm"}),
    panel("geomap", "Where the news happens (1° cells, ${granularity} windows in range)", """
        SELECT cell_lat AS latitude, cell_lon AS longitude, sum(event_count) AS events
        FROM gdelt.gold_geo_agg FINAL
        WHERE {g} AND $__timeFilter(window_start)
        GROUP BY latitude, longitude HAVING events >= 3""".format(g=G), 12, 13, 12, 11,
          options={"view": {"id": "coords", "lat": 25, "lon": 10, "zoom": 2},
                   "controls": {"showZoom": True, "mouseWheelZoom": True},
                   # CARTO (Grafana's "default") now watermarks "API KEY REQUIRED";
                   # OpenStreetMap tiles need no key.
                   "basemap": {"type": "osm-standard", "name": "Basemap", "config": {}},
                   "layers": [{"type": "markers", "name": "events",
                               "location": {"mode": "coords", "latitude": "latitude",
                                            "longitude": "longitude"},
                               "config": {"size": {"field": "events", "min": 1, "max": 10,
                                                   "fixed": 5},
                                          "color": {"field": "events",
                                                    "fixed": "dark-orange"},
                                          "fillOpacity": 0.5, "showLegend": True}}]}),

    # --- row 3: media attention + bursts over time ---------------------------
    timeseries("Media attention: top themes (share of articles)", """
        SELECT t.window_start AS time, t.topic AS theme,
               t.doc_count / tot.doc_count AS share
        FROM (SELECT window_start, topic, doc_count FROM gdelt.gold_topic_agg FINAL
              WHERE {g} AND topic_type = 'theme' AND $__timeFilter(window_start)
                AND topic IN (SELECT topic FROM gdelt.gold_topic_agg FINAL
                              WHERE {g} AND topic_type = 'theme' AND $__timeFilter(window_start)
                                AND {generic}
                              GROUP BY topic ORDER BY sum(doc_count) DESC LIMIT 6)) AS t
        INNER JOIN (SELECT window_start, doc_count FROM gdelt.gold_topic_agg FINAL
                    WHERE {g} AND topic_type = 'total' AND $__timeFilter(window_start)) AS tot
          USING (window_start)
        ORDER BY time""".format(g=G, generic=GENERIC), 0, 24, 12, 9, unit="percentunit"),
    timeseries("Bursts per window by subject type", """
        SELECT window_start AS time, subject_type, countIf(is_burst) AS bursts
        FROM gdelt.burst_scores FINAL
        WHERE {g} AND $__timeFilter(window_start)
        GROUP BY time, subject_type ORDER BY time""".format(g=G), 12, 24, 12, 9, stack=True),

    # --- row 4: geographical concentration -----------------------------------
    timeseries("Geographical concentration (effective number of countries)", """
        SELECT window_start AS time, effective_countries, top_share * 100 AS top_country_share_pct
        FROM gdelt.geo_concentration
        WHERE {g} AND $__timeFilter(window_start) ORDER BY time""".format(g=G), 0, 33, 12, 8,
               desc="1/HHI over countries' share of located events: low = coverage "
                    "concentrated on few countries."),
    panel("table", "Top country per window (latest 12)", """
        SELECT window_start, top_country, round(top_share * 100, 1) AS share_pct,
               countries, events
        FROM gdelt.geo_concentration
        WHERE {g} AND $__timeFilter(window_start)
        ORDER BY window_start DESC LIMIT 12""".format(g=G), 12, 33, 12, 8),

    # --- row 5: pipeline health (wall clock) ---------------------------------
    ops(timeseries("End-to-end latency per micro-batch (publish -> ClickHouse)", """
        SELECT inserted_at AS time, record_type, end_to_end_s
        FROM gdelt.pipeline_latency_batches WHERE $__timeFilter(inserted_at)
        ORDER BY time""", 0, 41, 12, 8, unit="s")),
    ops(timeseries("Spark processing rate (rows/s per query)", """
        SELECT ts AS time, query, processed_rows_per_sec
        FROM gdelt.stream_progress WHERE $__timeFilter(ts) AND num_input_rows > 0
        ORDER BY time""", 12, 41, 12, 8)),
    ops(timeseries("Ingest rate (records/s into Kafka)", """
        SELECT time, topic, greatest(d_off, 0) / d_s AS records_per_s FROM (
          SELECT ts AS time, topic,
                 end_offset - lagInFrame(end_offset) OVER w AS d_off,
                 dateDiff('millisecond', lagInFrame(ts) OVER w, ts) / 1000 AS d_s
          FROM gdelt.kafka_offsets
          WHERE consumer_group = '' AND $__timeFilter(ts)
          WINDOW w AS (PARTITION BY topic ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW))
        WHERE d_s > 0 AND d_s < 3600 ORDER BY time""", 0, 49, 12, 8)),
    ops(timeseries("Consumer lag (Spark from progress, ClickHouse from Kafka groups)", """
        SELECT time, consumer, lag FROM (
          SELECT ts AS time, toString(query) AS consumer, kafka_lag AS lag
          FROM gdelt.stream_progress WHERE $__timeFilter(ts)
          UNION ALL
          SELECT ts AS time, toString(consumer_group) AS consumer, lag
          FROM gdelt.kafka_offsets WHERE consumer_group != '' AND $__timeFilter(ts))
        ORDER BY time""", 12, 49, 12, 8)),
]

dashboard = {
    "uid": "gdelt-news",
    "title": "GDELT Global News Event Stream",
    "tags": ["gdelt", "streaming"],
    "timezone": "utc",
    "schemaVersion": 39,
    "version": 1,
    "editable": True,
    "refresh": "30s",
    "time": {"from": "2024-01-01T00:00:00.000Z", "to": "2024-01-09T00:00:00.000Z"},
    "templating": {"list": [
        {"name": "granularity", "label": "Window", "type": "custom",
         "query": "15m,1h,24h", "multi": False, "includeAll": False,
         "current": {"text": "1h", "value": "1h"},
         "options": [{"text": g, "value": g, "selected": g == "1h"}
                     for g in ("15m", "1h", "24h")]},
        {"name": "subject_type", "label": "Subjects", "type": "custom",
         "query": "theme,person,organization,country", "multi": True, "includeAll": False,
         "current": {"text": ["theme", "person", "organization", "country"],
                     "value": ["theme", "person", "organization", "country"]},
         "options": [{"text": s, "value": s, "selected": True}
                     for s in ("theme", "person", "organization", "country")]},
    ]},
    "panels": panels,
}

out = Path(__file__).resolve().parent / "dashboards" / "gdelt.json"
out.write_text(json.dumps(dashboard, indent=2) + "\n")
print("wrote {} ({} panels)".format(out, len(panels)))
