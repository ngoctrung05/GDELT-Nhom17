#!/bin/bash
# LocalStack init hook — runs once when the edge is ready (ready.d convention).
# Creates the W4 buckets idempotently:
#   gdelt-raw   : immutable raw zone (GDELT zip files, write-once, versioned)
#   gdelt-lake  : Iceberg warehouse (table metadata + data files)
set -euo pipefail

create_bucket() {
  local bucket=$1
  if awslocal s3api head-bucket --bucket "$bucket" 2>/dev/null; then
    echo "[init] bucket '$bucket' already exists"
  else
    echo "[init] creating bucket '$bucket'"
    awslocal s3api create-bucket --bucket "$bucket"
  fi
}

# Versioning on the raw zone makes accidental overwrites/deletes recoverable:
# raw objects are write-once; PUTs replace a version instead of destroying bytes.
create_bucket gdelt-raw
awslocal s3api put-bucket-versioning --bucket gdelt-raw --versioning-configuration Status=Enabled

create_bucket gdelt-lake

echo "[init] buckets ready:"
awslocal s3api list-buckets --query 'Buckets[].Name'
