"""Postgres, as a source or as a sink. Operators and hooks are imported lazily inside the build functions."""
from __future__ import annotations

from .base import (Action, Endpoint, FileLocation, RouteError, Step, choice_error, pg_table_error, python_operator,
                   text_error)

MEDIUMS = ("gcs", "s3")
WRITE_MODES = ("append", "truncate")
EXTRACT_FORMATS = ("csv", "json", "parquet")
_PD_KWARGS = {"csv": {"index": False}, "json": {"orient": "records", "lines": True}, "parquet": {"index": False}}


# ---- source ----
def _source_check(cfg: dict) -> list[str]:
    sql, table = cfg.get("sql"), cfg.get("table")
    if sql and table:
        return ["give either source.sql or source.table, not both"]
    if not sql and not table:
        return ["missing source.sql or source.table"]
    return text_error("source.sql", sql) if sql else pg_table_error("source.table", table)


def _extract(task_id: str, cfg: dict, dest: FileLocation) -> list[Action]:
    """Postgres query -> files in GCS or S3."""
    if dest.format not in EXTRACT_FORMATS:
        raise RouteError(f"postgres source cannot write {dest.format} files (use {', '.join(EXTRACT_FORMATS)})")
    sql = cfg.get("sql") or f"SELECT * FROM {cfg['table']}"

    def build() -> Step:
        if dest.medium == "gcs":
            from airflow.providers.google.cloud.transfers.postgres_to_gcs import PostgresToGCSOperator
            # server-side cursor: rows are streamed, so worker memory stays flat however large the table is
            # (measured: 4M rows peak 374 MB with it, 1.3 GB without)
            return Step(None, PostgresToGCSOperator, dict(
                postgres_conn_id=cfg["conn_id"], sql=sql, bucket=dest.bucket,
                filename=dest.pattern.replace("*", "{}"), export_format=dest.format, gcp_conn_id=dest.conn_id,
                use_server_side_cursor=True, cursor_itersize=20_000))
        import inspect

        from airflow.providers.amazon.aws.transfers.sql_to_s3 import SqlToS3Operator
        # newer Amazon provider versions renamed pd_kwargs to df_kwargs
        options = "df_kwargs" if "df_kwargs" in inspect.signature(SqlToS3Operator.__init__).parameters else "pd_kwargs"
        return Step(None, SqlToS3Operator, {
            "query": sql, "sql_conn_id": cfg["conn_id"], "s3_bucket": dest.bucket,
            "s3_key": dest.pattern.replace("*", "0"), "file_format": dest.format, options: _PD_KWARGS[dest.format],
            "aws_conn_id": dest.conn_id, "replace": True})
    return [Action("extract", build)]


SOURCE = Endpoint(
    system="postgres", role="source", kind="database", description="Read a Postgres query or table.",
    required=("conn_id",), check=_source_check, mediums=MEDIUMS, extract=_extract,
    settings={"conn_id": "Airflow Postgres connection", "sql": "query to read (or give table)",
              "table": "[schema.]table (or give sql)"})


# ---- sink ----
def _sink_check(cfg: dict) -> list[str]:
    errors = pg_table_error("sink.table", cfg["table"]) + choice_error("sink.write_mode", cfg.get("write_mode"), WRITE_MODES)
    chunk = cfg.get("chunk_rows")
    if chunk is not None and not (isinstance(chunk, int) and not isinstance(chunk, bool) and chunk > 0):
        errors.append(f"sink.chunk_rows must be a positive integer, got {chunk!r}")
    return errors


def _load(task_id: str, src: FileLocation, cfg: dict) -> list[Action]:
    """Files in GCS or S3 -> Postgres table (COPY, in one transaction). The table must already exist."""
    if src.format not in EXTRACT_FORMATS:
        raise RouteError(f"postgres sink cannot read {src.format} files (use {', '.join(EXTRACT_FORMATS)})")

    def build() -> Step:
        from .. import runtime
        return Step(None, python_operator(), {"op_kwargs": {
            "source": src.as_dict(), "conn_id": cfg["conn_id"], "table": cfg["table"],
            "write_mode": cfg.get("write_mode", "append"), "chunk_rows": cfg.get("chunk_rows", 50_000)}},
            fixed={"python_callable": runtime.load_files_to_postgres})
    return [Action("load", build)]


SINK = Endpoint(
    system="postgres", role="sink", kind="database", description="Load files into an existing Postgres table.",
    required=("conn_id", "table"), check=_sink_check, mediums=MEDIUMS, load=_load,
    settings={"conn_id": "Airflow Postgres connection", "table": "[schema.]table (must exist; columns are matched by name)",
              "write_mode": "append (default) | truncate (replace the table contents, atomically)",
              "chunk_rows": "rows per COPY batch (default 50000)"})
