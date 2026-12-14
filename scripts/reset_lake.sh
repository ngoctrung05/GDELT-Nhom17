#!/usr/bin/env bash
set -euo pipefail

# Purge all Iceberg catalog registrations for the `lake` catalog (JdbcCatalog
# rows in the lake-catalog Postgres). Use when the object store lost data
# and table metadata pointers dangle — e.g. LocalStack state was wiped while
# the catalog kept registrations (W5 incident). Data itself is rebuilt by
# `./scripts/build_silver.sh --rebuild` + `./scripts/run_streaming.sh`,
# both idempotent from Kafka + raw zone.

CONTAINER=${LAKE_CATALOG_CONTAINER:-gdelt-lake-catalog}

echo "Lake catalog rows before:"
docker exec "$CONTAINER" psql -U iceberg -d iceberg -t -c \
  "select catalog_name, table_namespace, table_name from iceberg_tables order by 1,2,3"

docker exec "$CONTAINER" psql -U iceberg -d iceberg -c \
  "delete from iceberg_tables where catalog_name = 'lake'"

echo "Catalog purged. Recreate tables via build_silver.sh --rebuild / run_streaming.sh."
