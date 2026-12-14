"""Column definitions shared across pipeline stages.

`GDELT_EVENT_COLS` is the ONLY schema definition for the raw GDELT 2.0 Events
payload: 61 columns, tab-delimited, no header row, one file every 15 minutes
at http://data.gdeltproject.org/gdeltv2/YYYYMMDDHHMMSS.export.CSV.zip.
The ingestion producer, the Kafka JSON envelope and the Silver table all derive
their field list from here — keep it in sync with any downstream DDL.

GDELT 1.0 vs 2.0 (do not regress): the daily files under /events/ are the
GDELT **1.0** product (58 columns, `dateadded` = YYYYMMDD). GDELT 2.0 adds the
three `*geo_adm2code` columns and makes `dateadded` a full UTC timestamp
YYYYMMDDHHMMSS (the 15-minute publication slot). This pipeline ingests 2.0.
"""

GDELT_EVENT_COLS = [
    "globaleventid", "sqldate", "monthyear", "year", "fractiondate",
    "actor1code", "actor1name", "actor1countrycode", "actor1knowngroupcode",
    "actor1ethniccode", "actor1religion1code", "actor1religion2code",
    "actor1type1code", "actor1type2code", "actor1type3code",
    "actor2code", "actor2name", "actor2countrycode", "actor2knowngroupcode",
    "actor2ethniccode", "actor2religion1code", "actor2religion2code",
    "actor2type1code", "actor2type2code", "actor2type3code",
    "isrootevent", "eventcode", "eventbasecode", "eventrootcode",
    "quadclass", "goldsteinscale", "nummentions", "numsources", "numarticles",
    "avgtone",
    "actor1geo_type", "actor1geo_fullname", "actor1geo_countrycode",
    "actor1geo_adm1code", "actor1geo_adm2code", "actor1geo_lat",
    "actor1geo_long", "actor1geo_featureid",
    "actor2geo_type", "actor2geo_fullname", "actor2geo_countrycode",
    "actor2geo_adm1code", "actor2geo_adm2code", "actor2geo_lat",
    "actor2geo_long", "actor2geo_featureid",
    "actiongeo_type", "actiongeo_fullname", "actiongeo_countrycode",
    "actiongeo_adm1code", "actiongeo_adm2code", "actiongeo_lat",
    "actiongeo_long", "actiongeo_featureid",
    "dateadded", "sourceurl",
]

assert len(GDELT_EVENT_COLS) == 61, "GDELT 2.0 Events must have exactly 61 columns"

# Kafka envelope on gdelt-events-raw (the canonical wire contract):
#   {"envelope_version": 2,
#    "ingest_date": "YYYY-MM-DD",        # UTC date of the 15-min source file
#    "source_file": "YYYYMMDDHHMMSS",    # the 15-min slot = raw-zone object id
#    "raw": {<61 GDELT fields as strings or null>}}
# v1 (retired) carried GDELT 1.0 daily rows without `source_file`.
ENVELOPE_VERSION = 2

# https: the plain-http endpoint now 301-redirects to https.
GDELT_V2_BASE_URL = "https://data.gdeltproject.org/gdeltv2"
SLOT_SECONDS = 15 * 60


def export_url(file_ts: str) -> str:
    """Source URL of the 15-minute Events export for slot YYYYMMDDHHMMSS."""
    return feed_url(file_ts, "events")


# ---------------------------------------------------------------------------
# GDELT 2.0 Global Knowledge Graph (GKG 2.1): one file per 15-min slot at
# gdeltv2/YYYYMMDDHHMMSS.gkg.csv.zip (lower-case ".gkg.csv"), 27 tab-delimited
# columns, no header, one row per news ARTICLE (not per event). Measured on a
# real slot (2024-01-01 12:00): 803 articles, 3.3 MB zipped / 10 MB raw —
# ~300 MB zipped/day, so GKG dominates the processed-data volume. The GCAM
# column alone is ~8.8 KB/row, which is why Kafka carries only a slim
# projection while the raw zone keeps the full verbatim zip.
# ---------------------------------------------------------------------------
GKG_COLS = [
    "gkgrecordid", "date", "sourcecollectionidentifier", "sourcecommonname",
    "documentidentifier", "counts", "v2counts", "themes", "v2themes",
    "locations", "v2locations", "persons", "v2persons", "organizations",
    "v2organizations", "v2tone", "dates", "gcam", "sharingimage",
    "relatedimages", "socialimageembeds", "socialvideoembeds", "quotations",
    "allnames", "amounts", "translationinfo", "extras",
]
assert len(GKG_COLS) == 27, "GKG 2.1 must have exactly 27 columns"

# Fields published to Kafka (gdelt-gkg-raw). V1 lists are used on purpose:
# `themes`/`persons`/`organizations` are already de-duplicated per article
# (verified: 0/803 rows repeat a theme), whereas the V2 variants repeat each
# mention with a character offset. ~1.1 KB/article on the wire.
GKG_KAFKA_FIELDS = [
    "gkgrecordid", "date", "sourcecollectionidentifier", "sourcecommonname",
    "documentidentifier", "themes", "locations", "persons", "organizations",
    "v2tone",
]
assert set(GKG_KAFKA_FIELDS) <= set(GKG_COLS)
GKG_ENVELOPE_VERSION = 1

# Feed registry: file suffix on the GDELT server + raw-zone sub-prefix.
FEEDS = {
    "events": {"suffix": ".export.CSV.zip", "prefix": "gdelt/v2/events/",
               "ncols": len(GDELT_EVENT_COLS)},
    "gkg": {"suffix": ".gkg.csv.zip", "prefix": "gdelt/v2/gkg/",
            "ncols": len(GKG_COLS)},
}


def feed_url(file_ts: str, feed: str = "events") -> str:
    """Source URL of the 15-minute `feed` file for slot YYYYMMDDHHMMSS."""
    return "{}/{}{}".format(GDELT_V2_BASE_URL, file_ts, FEEDS[feed]["suffix"])


def raw_s3_key(file_ts: str, feed: str = "events") -> str:
    """Object KEY (no bucket) for the archived 15-min `feed` file `file_ts`.

    Layout mirrors the GDELT source tree so an object is addressable from the
    envelope's `source_file` alone — this is the raw-zone lineage pointer in
    Silver. Render as ``s3://<bucket>/<key>`` at display sites.
    """
    assert len(file_ts) == 14 and file_ts.isdigit(), file_ts
    return "{}{}/{}/{}/{}{}".format(
        FEEDS[feed]["prefix"], file_ts[:4], file_ts[4:6], file_ts[6:8],
        file_ts, FEEDS[feed]["suffix"])


RAW_PREFIX = FEEDS["events"]["prefix"]
GKG_RAW_PREFIX = FEEDS["gkg"]["prefix"]
