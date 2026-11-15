"""BigQuery, as a source or as a sink. Operators are imported lazily inside the build functions."""
from __future__ import annotations

from .base import (BQ_FORMAT, Action, Endpoint, FileLocation, RouteError, Step, bq_table_error, choice_error,
                   text_error)

WRITE = ("WRITE_APPEND", "WRITE_TRUNCATE", "WRITE_EMPTY")
CREATE = ("CREATE_IF_NEEDED", "CREATE_NEVER")
GCP = "google_cloud_default"


def _query_job(sql: str, table: str, conn_id: str | None, write: str, create: str) -> Step:
    from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
    project, dataset, name = table.split(".")
    return Step(None, BigQueryInsertJobOperator, dict(
        gcp_conn_id=conn_id or GCP,
        configuration={"query": {
            "query": sql, "useLegacySql": False,
            "destinationTable": {"projectId": project, "datasetId": dataset, "tableId": name},
            "writeDisposition": write, "createDisposition": create}}))


# ---- source ----
def _source_check(cfg: dict) -> list[str]:
    sql, table = cfg.get("sql"), cfg.get("table")
    if sql and table:
        return ["give either source.sql or source.table, not both"]
    if not sql and not table:
        return ["missing source.sql or source.table"]
    if table:
        return bq_table_error("source.table", table)
    errors = text_error("source.sql", sql)
    if cfg.get("temp_table"):
        errors += bq_table_error("source.temp_table", cfg["temp_table"])
    return errors


def _extract(task_id: str, cfg: dict, dest: FileLocation) -> list[Action]:
    """BigQuery -> files in GCS. A source.sql is first materialised into source.temp_table."""
    if dest.medium != "gcs":                                       # the planner stages through GCS instead
        raise RouteError(f"bigquery can only export to gcs, not {dest.medium}")
    conn, table, actions = cfg.get("conn_id") or GCP, cfg.get("table"), []
    if cfg.get("sql"):
        table = cfg.get("temp_table")
        if not table:
            raise RouteError("source.temp_table (project.dataset.table) is required when source.sql feeds "
                             "anything other than a BigQuery table")
        actions.append(Action("query", lambda: _query_job(cfg["sql"], table, conn, "WRITE_TRUNCATE",
                                                          "CREATE_IF_NEEDED")))

    def export() -> Step:
        from airflow.providers.google.cloud.transfers.bigquery_to_gcs import BigQueryToGCSOperator
        return Step(None, BigQueryToGCSOperator, dict(
            source_project_dataset_table=table, destination_cloud_storage_uris=[dest.uri()],
            export_format=BQ_FORMAT[dest.format], print_header=True, gcp_conn_id=conn))
    return [*actions, Action("extract", export)]


def _query_to_table(task_id: str, source: dict, sink: dict) -> list[Action]:
    """BigQuery -> BigQuery stays inside BigQuery: one query job, no staging."""
    sql = source.get("sql") or f"SELECT * FROM `{source['table']}`"
    return [Action("query", lambda: _query_job(
        sql, sink["table"], sink.get("conn_id"), sink.get("write_disposition", "WRITE_TRUNCATE"),
        sink.get("create_disposition", "CREATE_IF_NEEDED")))]


SOURCE = Endpoint(
    system="bigquery", role="source", kind="database",
    description="Read a BigQuery table, or the result of a query.",
    check=_source_check, mediums=("gcs",), extract=_extract, direct={"bigquery": _query_to_table},
    settings={"sql": "standard SQL (or give table)", "table": "project.dataset.table (or give sql)",
              "temp_table": "needed with sql when the sink is not BigQuery: the query result is stored here first",
              "conn_id": "Google Cloud connection (default google_cloud_default)"})


# ---- sink ----
def _sink_check(cfg: dict) -> list[str]:
    return (bq_table_error("sink.table", cfg["table"])
            + choice_error("sink.write_disposition", cfg.get("write_disposition"), WRITE)
            + choice_error("sink.create_disposition", cfg.get("create_disposition"), CREATE))


def _load(task_id: str, src: FileLocation, cfg: dict) -> list[Action]:
    """Files in GCS -> BigQuery table."""
    if src.medium != "gcs":
        raise RouteError(f"bigquery can only load from gcs, not {src.medium}")

    def build() -> Step:
        from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
        kwargs = dict(
            bucket=src.bucket, source_objects=list(src.patterns), destination_project_dataset_table=cfg["table"],
            source_format=BQ_FORMAT[src.format],
            write_disposition=cfg.get("write_disposition", "WRITE_APPEND"),
            create_disposition=cfg.get("create_disposition", "CREATE_IF_NEEDED"),
            autodetect=cfg.get("autodetect", True), gcp_conn_id=cfg.get("conn_id") or GCP)
        if src.format == "csv":
            kwargs["skip_leading_rows"] = src.skip_leading_rows
        return Step(None, GCSToBigQueryOperator, kwargs)
    return [Action("load", build)]


SINK = Endpoint(
    system="bigquery", role="sink", kind="database", description="Write into a BigQuery table.",
    required=("table",), check=_sink_check, mediums=("gcs",), load=_load,
    settings={"table": "project.dataset.table", "write_disposition": "WRITE_APPEND (default) | WRITE_TRUNCATE | WRITE_EMPTY "
              "(WRITE_TRUNCATE when the source is BigQuery)", "create_disposition": "CREATE_IF_NEEDED (default) | CREATE_NEVER",
              "autodetect": "let BigQuery infer the schema (default true)",
              "conn_id": "Google Cloud connection (default google_cloud_default)"})
