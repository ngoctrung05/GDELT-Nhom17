"""Raw-zone object storage for GDELT export files.

GDELT 2.0 15-minute zips (Events exports and GKG files) are archived
verbatim (immutable bytes) before anything is published downstream:

    s3://<raw-bucket>/gdelt/v2/events/YYYY/MM/DD/YYYYMMDDHHMMSS.export.CSV.zip
    s3://<raw-bucket>/gdelt/v2/gkg/YYYY/MM/DD/YYYYMMDDHHMMSS.gkg.csv.zip

Object metadata carries sha256 + byte size + source URL, so the raw zone is
self-verifying and the Silver layer can point at its origin file. Two
backends behind one client interface (``RAW_STORE``):

  * ``s3`` (default) — plain S3 API (see `S3_ENDPOINT_URL`): the LocalStack
    service in docker-compose / k3d, or any S3-compatible store (MinIO is no
    longer publicly distributed; the brief allows any equivalent).
  * ``gcs`` — Google Cloud Storage through the official client and
    Application Default Credentials: on GKE the Workload Identity metadata
    server, so no key of any kind exists (organizations created since 2024
    block service-account keys *and* HMAC keys by default). `GcsS3Client`
    exposes the small boto3 subset used here, so callers are unchanged.

Write-once contract: an existing key is never overwritten. Re-running an
archive for a slot is a no-op unless `force=True`, in which case bucket
versioning retains the previous object.
"""

import hashlib
import logging
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common.gdelt_columns import raw_s3_key  # noqa: E402

logger = logging.getLogger(__name__)

DEFAULT_ENDPOINT = "http://localhost:4566"
DEFAULT_BUCKET = "gdelt-raw"


def store_from_env() -> str:
    return os.getenv("RAW_STORE", "s3").lower()


def endpoint_from_env() -> str:
    if store_from_env() == "gcs":
        return "gcs (Application Default Credentials)"
    return os.getenv("S3_ENDPOINT_URL", DEFAULT_ENDPOINT)


def uri_scheme() -> str:
    """URI scheme of the raw zone, for lineage columns and reports."""
    return "gs" if store_from_env() == "gcs" else "s3"


def bucket_from_env() -> str:
    return os.getenv("S3_RAW_BUCKET", DEFAULT_BUCKET)


class GcsS3Client:
    """The boto3 S3 calls this repo makes (head/put/get object, head bucket,
    list_objects_v2 paginator), served by google-cloud-storage. Errors are
    raised as botocore ClientError with S3-style codes, so callers' existing
    error handling applies unchanged."""

    def __init__(self, project=None):
        from google.cloud import storage

        self._client = storage.Client(project=project or os.getenv("GCP_PROJECT") or None)

    @staticmethod
    def _error(code: str, op: str, exc: Exception):
        from botocore.exceptions import ClientError

        return ClientError({"Error": {"Code": code, "Message": str(exc)}}, op)

    def _call(self, op, fn):
        from google.api_core import exceptions as gexc

        try:
            return fn()
        except gexc.NotFound as e:
            raise self._error("404", op, e) from e
        except gexc.Forbidden as e:
            raise self._error("403", op, e) from e

    def head_bucket(self, Bucket):
        self._call("HeadBucket", lambda: self._client.get_bucket(Bucket))
        return {}

    def head_object(self, Bucket, Key):
        blob = self._call("HeadObject", lambda: self._client.bucket(Bucket).get_blob(Key))
        if blob is None:
            raise self._error("404", "HeadObject", FileNotFoundError(Key))
        return {"ContentLength": blob.size, "Metadata": dict(blob.metadata or {}),
                "VersionId": str(blob.generation)}

    def put_object(self, Bucket, Key, Body, ContentType=None, Metadata=None):
        blob = self._client.bucket(Bucket).blob(Key)
        blob.metadata = dict(Metadata or {})
        self._call("PutObject", lambda: blob.upload_from_string(
            Body, content_type=ContentType or "application/octet-stream"))
        return {"VersionId": str(blob.generation)}

    def get_object(self, Bucket, Key):
        import io

        data = self._call("GetObject",
                          lambda: self._client.bucket(Bucket).blob(Key).download_as_bytes())
        return {"Body": io.BytesIO(data)}

    def get_paginator(self, name):
        if name != "list_objects_v2":
            raise NotImplementedError(name)
        client, call = self._client, self._call

        class _Paginator:
            @staticmethod
            def paginate(Bucket, Prefix=""):
                pages = call("ListObjectsV2",
                             lambda: client.list_blobs(Bucket, prefix=Prefix).pages)
                for page in pages:
                    yield {"Contents": [{"Key": b.name, "Size": b.size} for b in page]}

        return _Paginator()


def make_client():
    """Raw-zone client: GcsS3Client when RAW_STORE=gcs, otherwise a path-style
    boto3 S3 client from the S3_* environment variables."""
    if store_from_env() == "gcs":
        return GcsS3Client()
    import boto3
    from botocore.config import Config

    opts = dict(s3={"addressing_style": "path"}, retries={"max_attempts": 3})
    try:
        # botocore >= 1.36 adds CRC checksums / aws-chunked uploads by default,
        # which S3-compatible stores (GCS XML API with HMAC keys, older
        # LocalStack) reject; only send checksums when an API requires them.
        config = Config(request_checksum_calculation="when_required",
                        response_checksum_validation="when_required", **opts)
    except TypeError:  # older botocore without these options
        config = Config(**opts)
    return boto3.client(
        "s3",
        endpoint_url=endpoint_from_env(),
        region_name=os.getenv("S3_REGION", "us-east-1"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("S3_SECRET_ACCESS_KEY", "test"),
        config=config,
    )


def head_key(client, bucket: str, key: str):
    """Return existing object info, or None."""
    from botocore.exceptions import ClientError

    try:
        resp = client.head_object(Bucket=bucket, Key=key)
        return {
            "size": resp["ContentLength"],
            "sha256": resp.get("Metadata", {}).get("sha256", ""),
        }
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def archive_zip(client, file_ts: str, zip_bytes: bytes, source_url: str,
                bucket: str = None, force: bool = False,
                feed: str = "events") -> dict:
    """Write-once upload of one 15-min `feed` file (slot YYYYMMDDHHMMSS).
    Returns {key, status, sha256, size}."""
    bucket = bucket or bucket_from_env()
    key = raw_s3_key(file_ts, feed)
    sha256 = hashlib.sha256(zip_bytes).hexdigest()
    size = len(zip_bytes)

    existing = head_key(client, bucket, key)
    if existing and not force:
        status = "exists"
        if existing["sha256"] and existing["sha256"] != sha256:
            status = "exists-conflict"
            logger.warning(
                "raw object %s exists with a DIFFERENT checksum (%s vs %s) — "
                "source file changed upstream? Refusing to overwrite (write-once).",
                key, existing["sha256"][:12], sha256[:12],
            )
        logger.info("raw archive: %s already present (%s), skipping upload", key, status)
        return {"key": key, "status": status, "sha256": existing["sha256"] or sha256,
                "size": existing["size"]}

    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=zip_bytes,
        ContentType="application/zip",
        Metadata={
            "sha256": sha256,
            "source-url": source_url,
            "archive-reason": "gdelt-v2-raw-zone",
            "feed": feed,
            "archived-at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
    )
    logger.debug("raw archive: uploaded %s://%s/%s (%d bytes, sha256 %s)",
                 uri_scheme(), bucket, key, size, sha256[:12])
    return {"key": key, "status": "uploaded", "sha256": sha256, "size": size}


def require_ready(client, bucket: str) -> None:
    """Fail fast with a helpful message if the bucket does not exist."""
    from botocore.exceptions import ClientError

    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as e:
        raise SystemExit(
            "raw-zone bucket '{}' not reachable at {} ({}). "
            "Compose: start the storage stack with `docker compose up -d` "
            "(buckets are auto-created); GKE: check the bucket and the "
            "Workload Identity binding (k8s/gke/10-create-cluster.sh); "
            "or pass --no-archive.".format(
                bucket, endpoint_from_env(),
                e.response.get("Error", {}).get("Code", "unknown")),
        )


def read_zip(client, file_ts: str, feed: str = "events", bucket: str = None):
    """Bytes of an archived slot, or None if it was never archived (GDELT
    skipped the slot). The replay tool reads the raw zone through this, so a
    replay is byte-identical to the original ingestion."""
    from botocore.exceptions import ClientError

    try:
        resp = client.get_object(Bucket=bucket or bucket_from_env(),
                                 Key=raw_s3_key(file_ts, feed))
    except ClientError as e:
        if e.response.get("Error", {}).get("Code", "") in ("404", "NoSuchKey"):
            return None
        raise
    return resp["Body"].read()
