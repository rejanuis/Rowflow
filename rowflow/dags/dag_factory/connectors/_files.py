"""Shared logic of the two file-location connectors (gcs, s3). Pure Python."""
from __future__ import annotations

from .base import (DEFAULT_CONN, Endpoint, FileLocation, RouteError, finish_sink_key, infer_format,
                   normalize_format, parse_uri)


def location(medium: str, role: str, cfg: dict) -> FileLocation:
    """Normalise a files config (uri, or bucket + objects/prefix) into a FileLocation."""
    if cfg.get("uri"):
        _, bucket, key = parse_uri(cfg["uri"], want=medium, key=f"{role}.uri")
        keys = [key]
    elif role == "source":
        bucket, keys = cfg["bucket"], list(cfg["objects"])
    else:
        folder = (cfg.get("prefix") or "").strip("/")
        bucket, keys = cfg["bucket"], [folder + "/" if folder else ""]
    fmt = normalize_format(cfg.get("format") or infer_format(keys[0]), f"{role}.format", default="csv")
    if role == "sink":
        keys = [finish_sink_key(keys[0], fmt)]
    return FileLocation(medium=medium, bucket=bucket, patterns=tuple(keys), format=fmt,
                        conn_id=cfg.get("conn_id") or DEFAULT_CONN[medium],
                        skip_leading_rows=int(cfg.get("skip_leading_rows", 1)))


def check(medium: str, role: str, cfg: dict) -> list[str]:
    errors = []
    if cfg.get("uri"):
        try:
            parse_uri(cfg["uri"], want=medium, key=f"{role}.uri")
        except RouteError as e:
            errors.append(str(e))
    else:
        if not (isinstance(cfg.get("bucket"), str) and cfg["bucket"].strip()):
            errors.append(f"missing {role}.bucket (or give {role}.uri)")
        if role == "source":
            objects = cfg.get("objects")
            if objects in (None, "", []):
                errors.append("missing source.objects (or give source.uri)")
            elif not isinstance(objects, list) or not all(isinstance(o, str) for o in objects):
                errors.append("source.objects must be a list of strings")
    try:
        normalize_format(cfg.get("format") or (infer_format(cfg["uri"]) if cfg.get("uri") else None),
                         f"{role}.format", default="csv")
    except RouteError as e:
        errors.append(str(e))
    return errors


def endpoints(medium: str, label: str, conn_help: str):
    """(SOURCE, SINK) for a file medium."""
    common = {"uri": f"{label} location, e.g. {'gs' if medium == 'gcs' else 's3'}://bucket/path/*.csv",
              "bucket": "alternative to uri", "format": "csv (default) | json | parquet | avro; inferred from the extension",
              "conn_id": conn_help}
    source = Endpoint(
        system=medium, role="source", kind="files", description=f"Read files from {label}.",
        check=lambda cfg: check(medium, "source", cfg), location=lambda cfg: location(medium, "source", cfg),
        settings={**common, "objects": "list of keys, prefixes or wildcards (with bucket)",
                  "skip_leading_rows": "csv header rows to skip when loading into a database (default 1)"})
    sink = Endpoint(
        system=medium, role="sink", kind="files", description=f"Write files to {label}.",
        check=lambda cfg: check(medium, "sink", cfg), location=lambda cfg: location(medium, "sink", cfg),
        settings={**common, "prefix": "folder inside bucket (with bucket); files are named part-*.<format>"})
    return source, sink
