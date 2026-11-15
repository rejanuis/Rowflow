"""Object-storage access shared by runtime steps and quality checks. Hooks are imported lazily (worker side)."""
from __future__ import annotations

import fnmatch
from datetime import datetime
from typing import NamedTuple

from .connectors.base import has_wildcard, literal_prefix


class FileInfo(NamedTuple):
    key: str
    size: int
    updated: datetime | None


def matches(pattern: str, key: str) -> bool:
    """Wildcards use glob rules ('*' also crosses '/'); a plain pattern is one object or a whole folder."""
    if has_wildcard(pattern):
        return fnmatch.fnmatchcase(key, pattern)
    return key == pattern or key.startswith(pattern if pattern.endswith("/") else pattern + "/")


def client(medium: str, conn_id: str):
    """google-cloud-storage Client (gcs) or boto3 S3 client (s3) for an Airflow connection."""
    if medium == "gcs":
        from airflow.providers.google.cloud.hooks.gcs import GCSHook
        return GCSHook(gcp_conn_id=conn_id).get_conn()
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    return S3Hook(aws_conn_id=conn_id).get_conn()


def _walk(medium: str, cli, bucket: str, prefix: str):
    if medium == "gcs":
        for blob in cli.list_blobs(bucket, prefix=prefix or None):
            yield FileInfo(blob.name, int(blob.size or 0), blob.updated)
        return
    for page in cli.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield FileInfo(obj["Key"], int(obj["Size"]), obj["LastModified"])


def list_objects(medium: str, bucket: str, patterns, conn_id: str, cli=None) -> list[FileInfo]:
    """Objects matching any pattern, sorted by key, without folder placeholder objects."""
    cli = cli or client(medium, conn_id)
    found: dict[str, FileInfo] = {}
    for pattern in patterns:
        for info in _walk(medium, cli, bucket, literal_prefix(pattern)):
            if not info.key.endswith("/") and matches(pattern, info.key):
                found[info.key] = info
    return [found[k] for k in sorted(found)]
