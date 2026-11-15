"""Code that runs inside Airflow tasks (on the worker). Hooks and heavy libraries are imported lazily.

copy_objects             files -> files between any two of gcs / s3 (server-side copy when the medium is the same)
load_files_to_postgres   files (csv / json lines / parquet) in gcs or s3 -> Postgres table, one transaction
"""
from __future__ import annotations

import io
import json
import logging
import os
import re
import tempfile

from .connectors.base import folder_of, has_wildcard
from .storage import client, list_objects, matches

log = logging.getLogger(__name__)
COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _relative(key: str, patterns) -> str:
    """Path of an object below the folder of the pattern it matched, so sub-folders survive a copy."""
    for pattern in patterns:
        if matches(pattern, key):
            if has_wildcard(pattern) or key == pattern:                  # wildcard or single object: its folder
                folder = folder_of(pattern)
            else:                                                        # plain prefix: keep what is below it
                folder = pattern if pattern.endswith("/") else pattern + "/"
            return key[len(folder):] if key.startswith(folder) else key.rsplit("/", 1)[-1]
    return key.rsplit("/", 1)[-1]


def _download(medium, cli, bucket, key, path):
    if medium == "gcs":
        cli.bucket(bucket).blob(key).download_to_filename(path)
    else:
        cli.download_file(bucket, key, path)


def _upload(medium, cli, bucket, key, path):
    if medium == "gcs":
        cli.bucket(bucket).blob(key).upload_from_filename(path)
    else:
        cli.upload_file(path, bucket, key)


def copy_objects(*, source: dict, dest: dict) -> int:
    """Copy every object matching source.patterns into the folder of dest.patterns[0]."""
    src_cli = client(source["medium"], source["conn_id"])
    dst_cli = src_cli if (dest["medium"], dest["conn_id"]) == (source["medium"], source["conn_id"]) \
        else client(dest["medium"], dest["conn_id"])
    objects = list_objects(source["medium"], source["bucket"], source["patterns"], source["conn_id"], src_cli)
    if not objects:
        raise ValueError(f"no objects match {source['patterns']} in {source['medium']}://{source['bucket']}")
    target = folder_of(dest["patterns"][0])
    same_medium = source["medium"] == dest["medium"]
    for obj in objects:
        new_key = target + _relative(obj.key, source["patterns"])
        if same_medium and source["medium"] == "gcs":                    # server-side copy, no data through the worker
            blob = src_cli.bucket(source["bucket"]).blob(obj.key)
            src_cli.bucket(source["bucket"]).copy_blob(blob, dst_cli.bucket(dest["bucket"]), new_key)
        elif same_medium:
            dst_cli.copy({"Bucket": source["bucket"], "Key": obj.key}, dest["bucket"], new_key)
        else:
            with tempfile.TemporaryDirectory() as tmp:
                path = os.path.join(tmp, "object")
                _download(source["medium"], src_cli, source["bucket"], obj.key, path)
                _upload(dest["medium"], dst_cli, dest["bucket"], new_key, path)
    log.info("copied %d object(s) to %s://%s/%s", len(objects), dest["medium"], dest["bucket"], target)
    return len(objects)


# ---- files -> postgres ----
def _frames(path: str, fmt: str, chunk_rows: int):
    import pandas as pd
    if fmt == "csv":
        yield from pd.read_csv(path, chunksize=chunk_rows)
    elif fmt == "json":
        yield from pd.read_json(path, lines=True, chunksize=chunk_rows)
    elif fmt == "parquet":
        import pyarrow.parquet as pq
        for batch in pq.ParquetFile(path).iter_batches(batch_size=chunk_rows):
            yield batch.to_pandas()
    else:
        raise ValueError(f"unsupported format {fmt}")


def _jsonify(value):
    return json.dumps(value, default=str) if isinstance(value, (dict, list)) else value


def _copy_frame(cur, table: str, frame) -> int:
    bad = [c for c in frame.columns if not COLUMN_RE.match(str(c))]
    if bad:
        raise ValueError(f"column names not usable as Postgres identifiers: {bad}")
    for column in frame.columns:                                         # nested values -> JSON text
        if frame[column].dtype == object:
            frame[column] = frame[column].map(_jsonify)
    frame = frame.convert_dtypes()                                       # keep integers with NULLs as integers
    buf = io.StringIO()
    frame.to_csv(buf, index=False, header=False)
    sql = f"COPY {table} ({', '.join(map(str, frame.columns))}) FROM STDIN WITH (FORMAT csv)"
    buf.seek(0)
    if hasattr(cur, "copy_expert"):                                      # psycopg2
        cur.copy_expert(sql, buf)
    else:                                                                # psycopg 3
        with cur.copy(sql) as copy:
            copy.write(buf.getvalue())
    return len(frame)


def load_files_to_postgres(*, source: dict, conn_id: str, table: str, write_mode: str = "append",
                           chunk_rows: int = 50_000) -> int:
    """COPY all matching files into `table`. Truncate + load happen in one transaction: all or nothing."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    cli = client(source["medium"], source["conn_id"])
    objects = list_objects(source["medium"], source["bucket"], source["patterns"], source["conn_id"], cli)
    if not objects:
        raise ValueError(f"no files match {source['patterns']} in {source['medium']}://{source['bucket']}")
    conn = PostgresHook(postgres_conn_id=conn_id).get_conn()
    total = 0
    try:
        with conn.cursor() as cur:
            if write_mode == "truncate":
                cur.execute(f"TRUNCATE TABLE {table}")
            for obj in objects:
                with tempfile.TemporaryDirectory() as tmp:
                    path = os.path.join(tmp, "data")
                    _download(source["medium"], cli, source["bucket"], obj.key, path)
                    for frame in _frames(path, source["format"], chunk_rows):
                        total += _copy_frame(cur, table, frame)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    log.info("loaded %d row(s) from %d file(s) into %s", total, len(objects), table)
    return total
