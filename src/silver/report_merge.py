#!/usr/bin/env python3
"""
Merge the raw-zone inventory and the Silver DQ section into
docs/data_quality_report.md (W4 deliverable).

Called by scripts/run_dq_report.sh after both generators have run:
  - src/storage/raw_inventory.py   (host, boto3)
  - src/silver/dq_report.py        (Spark, inside the gdelt-spark container)
"""

import argparse
from datetime import datetime, timezone

HEADER = """# Data Quality Report — Raw + Silver (Weeks 4–6)

**Generated:** {now}
**Pipeline:** GDELT 2.0 Events + GKG → raw zone (S3, `gdelt-raw`) → Kafka
(`gdelt-events-raw`, `gdelt-gkg-raw`) → Spark → Iceberg Silver
(`lake.silver.gdelt_events`, `lake.silver.gdelt_gkg`; warehouse on `gdelt-lake`,
JdbcCatalog on Postgres)

Regenerate: `./scripts/run_dq_report.sh`

## Design decisions recorded here

- **Source is GDELT 2.0 Events** (61 columns, one export every 15 minutes
  under `gdeltv2/`), not the GDELT 1.0 daily files under `events/` that W3–W5
  first ingested by mistake (58 columns, date-only `dateadded`).
- **Raw zone is immutable and write-once.** Files are archived at
  `gdelt/v2/events/YYYY/MM/DD/YYYYMMDDHHMMSS.export.CSV.zip` with `sha256` +
  source URL in object metadata; re-ingesting a slot never overwrites (bucket versioning is
  the safety net). The ingestion path is *archive to raw first, then produce to
  Kafka*, so no downstream row can exist without its raw origin.
- **Object store is LocalStack (S3 API), not MinIO.** MinIO ended public
  distribution in 2025 (Docker Hub/ghcr images and dl.min.io binaries return
  404/410), which breaks the course requirement for reproducible builds. The
  brief allows justified equivalents; every client here reaches storage purely
  through the S3 API with `S3_ENDPOINT_URL`, so pointing at MinIO/S3-native in
  the K8s migration is a config change, not a code change.
- **Silver keeps flagged rows with `dq_flags`/`is_valid` columns** instead of
  dropping or quarantining, so validation is measurable and reversible.
- **Dedup is idempotent by construction**: micro-batch `row_number()` plus
  Iceberg `MERGE INTO` on `(globaleventid, event_date)`; replaying ingestion
  (a W9 feature) cannot duplicate Silver rows.
- **Event time semantics**: `event_time` = `dateadded` (YYYYMMDDHHMMSS UTC,
  the 15-minute slot in which GDELT first saw the event in the news) — the
  axis for news-attention windows and burst detection. `sqldate` is the day
  the event occurred (day resolution) and is kept as `occurred_date`.
  `fractiondate` is GDELT's decimal-year approximation
  `year + ((month-1)*30 + day)/365` (4 decimals) of `sqldate` — NOT a time of
  day (verified on real exports: 20240102 -> 2024.0055, 20231226 ->
  2023.9753); it is only a consistency check (`fractiondate_mismatch`).
- **Country codes**: actor codes validate against ISO 3166-1 alpha-3 plus
  GDELT's historic/regional actor codes (alliances, continental bodies, sea
  regions — e.g. `EUR`, `ASEAN`→`SEA`, `NATO`→`WST`); geo codes against the
  FIPS-style alpha-2 dictionary including non-state designations (`GZ`, `WE`,
  `KV`) and seas (`OS`, `OC`). Allow-list entries were added from the previous
  report's "unknown" listings, each verified against the row's own
  name/fullname columns; remaining unknowns are flagged and listed below.
- **GKG (W6) is one row per news article**, not per event: 27 columns in the
  raw zone (`gdelt/v2/gkg/…`), a slim 10-field projection on Kafka (the GCAM
  block alone is ~8.8 KB/row). Silver splits the V1 `themes`/`persons`/
  `organizations` lists into arrays (already one entry per article), parses
  V1 locations into structs and V2Tone into numbers. Hard flags:
  `missing_pub_time`, `pub_time_not_slot`, `out_of_range_tone`,
  `missing_document_url`; `no_themes` (~12% of articles) is informational.
- **Event codes** accept GDELT's 3-digit CAMEO roots and the 4-digit extended
  codes introduced in 2023+ files (first two digits match `eventrootcode`).
"""


def main() -> int:
    ap = argparse.ArgumentParser(description="Merge raw + silver sections into the DQ report")
    ap.add_argument("--raw", required=True)
    ap.add_argument("--silver", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    with open(args.raw) as f:
        raw = f.read().strip()
    with open(args.silver) as f:
        silver = f.read().strip()

    report = HEADER.format(now=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))
    report += "\n---\n\n" + raw + "\n\n---\n\n" + silver + "\n"
    with open(args.out, "w") as f:
        f.write(report)
    print("[merge] wrote {}".format(args.out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
