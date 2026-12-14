#!/usr/bin/env python3
"""Ad-hoc Spark SQL over the Iceberg lake (catalog `lake`).

  Compose:     ./scripts/lake_query.sh "SELECT count(*) FROM lake.silver.gdelt_gkg"
  Kubernetes:  k8s/bin/spark-job.sh tools/lake_query.py "SHOW TABLES IN lake.gold"

Each argument is one statement; results print as text tables (up to --limit
rows, default 50). Useful statements:
  SHOW TABLES IN lake.silver / lake.gold
  DESCRIBE TABLE lake.gold.gdelt_burst_scores
  SELECT * FROM lake.gold.gdelt_window_topic_counts.snapshots   (Iceberg metadata)
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.pipeline import build_spark, shutdown  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Spark SQL over the Iceberg lake")
    ap.add_argument("sql", nargs="+", help="SQL statement(s)")
    ap.add_argument("--limit", type=int, default=50)
    args = ap.parse_args()
    spark = build_spark("gdelt-lake-query")
    spark.sparkContext.setLogLevel("ERROR")
    code = 0
    for stmt in args.sql:
        print("\n>>> " + stmt, flush=True)
        try:
            spark.sql(stmt).show(args.limit, truncate=60)
        except Exception as e:  # noqa: BLE001 — report and continue
            print("ERROR: {}".format(str(e).splitlines()[0]), flush=True)
            code = 1
    sys.stdout.flush()
    return shutdown(spark, code)


if __name__ == "__main__":
    sys.exit(main())
