"""A payload shaped like one row of v_dag_metadata: nested groups, tasks with different source / sink
combinations, dynamic mapping and quality checks."""
import copy


def _task(task_id, source, sink, group_id=None, *, source_type, sink_type, staging=None, **extra):
    return {"task_id": task_id, "group_id": group_id, "source_type": source_type, "sink_type": sink_type, "source_config": source, "sink_config": sink,
            "staging_config": staging or {}, "mapping": None, "params": {}, **extra}


def _check(check_id, scope, check_type, params=None, **extra):
    return {"check_id": check_id, "scope": scope, "task_id": None, "group_id": None, "check_type": check_type,
            "params": params or {}, "target": None, "on_fail": "fail", "blocking": False, **extra}


PAYLOAD = {
    "dag_id": "sales_daily", "team_name": "data-eng", "project_name": "sales", "description": None,
    "schedule": "0 2 * * *", "start_date": "2026-01-01", "max_active_runs": 1, "default_args": {}, "tags": [],
    "groups": [{"group_id": "ingest", "parent_group": None}, {"group_id": "ingest_pg", "parent_group": "ingest"},
               {"group_id": "mart", "parent_group": None}, {"group_id": "lake", "parent_group": None}],
    "tasks": [
        # database and file endpoints in several combinations
        _task("orders_gcs", {"bucket": "raw", "objects": ["orders/*.csv"]}, {"table": "proj.raw.orders"}, "ingest",
              source_type="gcs", sink_type="bigquery", params={"retries": 2}),
        _task("customers_pg", {"conn_id": "pg", "sql": "select 1"},
              {"table": "proj.raw.customers"}, "ingest_pg", source_type="postgres", sink_type="bigquery",
              staging={"uri": "gs://stg/staging/airflow", "format": "json"}),
        _task("multi_tables", {"bucket": "raw", "format": "parquet"}, {}, "ingest", source_type="gcs", sink_type="bigquery", mapping=[
            {"source": {"objects": ["a/*.parquet"]}, "sink": {"table": "proj.raw.a"}},
            {"source": {"objects": ["b/*.parquet"]}, "sink": {"table": "proj.raw.b"}}]),
        _task("daily_mart", {"sql": "select 1"}, {"table": "proj.mart.daily"}, "mart",
              source_type="bigquery", sink_type="bigquery"),
        _task("export_csv", {"table": "proj.mart.daily"}, {"uri": "gs://exports/daily/*.csv"},
              source_type="bigquery", sink_type="gcs"),
        # more combinations
        _task("orders_to_s3", {"conn_id": "pg", "sql": "select * from orders"},
              {"uri": "s3://lake/orders/{{ ds_nodash }}/", "format": "parquet"}, "lake",
              source_type="postgres", sink_type="s3"),
        _task("mart_to_s3", {"table": "proj.mart.daily"}, {"uri": "s3://lake/mart/", "format": "csv"}, "lake",
              source_type="bigquery", sink_type="s3", staging={"uri": "gs://stg/staging"}),
        _task("s3_to_pg", {"uri": "s3://lake/orders/{{ ds_nodash }}/*.parquet"},
              {"conn_id": "pg", "table": "public.orders_copy", "write_mode": "truncate"}, "lake",
              source_type="s3", sink_type="postgres"),
    ],
    "dependencies": [{"upstream": "orders_gcs", "downstream": "daily_mart"},
                     {"upstream": "customers_pg", "downstream": "daily_mart"},
                     {"upstream": "multi_tables", "downstream": "daily_mart"},
                     {"upstream": "daily_mart", "downstream": "export_csv"},
                     {"upstream": "daily_mart", "downstream": "mart_to_s3"},
                     {"upstream": "orders_to_s3", "downstream": "s3_to_pg"}],
    "group_dependencies": [
        # a whole group before a whole group (including its quality gate)
        {"upstream_group": "ingest", "upstream_task": None, "downstream_group": "mart", "downstream_task": None},
        # a group before one task, and one task before a group
        {"upstream_group": "mart", "upstream_task": None, "downstream_group": None, "downstream_task": "export_csv"},
        {"upstream_group": None, "upstream_task": "export_csv", "downstream_group": "lake", "downstream_task": None},
    ],
    "quality_checks": [
        # blocking: runs right after the task; daily_mart waits for it
        _check("orders_not_empty", "task", "row_count", {"min_rows": 1}, task_id="orders_gcs", blocking=True),
        # not blocking: runs in the gate at the end of the task's group (ingest_pg)
        _check("customers_unique", "task", "unique", {"columns": ["customer_id"]}, task_id="customers_pg"),
        # group scope with an explicit target
        _check("mart_fresh", "group", "freshness", {"column": "order_ts", "max_age_hours": 30}, group_id="mart",
               target={"type": "bigquery", "table": "proj.mart.daily"}, on_fail="warn"),
        # a file sink checked through the sink itself
        _check("lake_files", "task", "files", {"min_files": 1}, task_id="orders_to_s3"),
        # dag scope: runs in the very last task
        _check("export_present", "dag", "files", {"min_files": 1}, target={"type": "gcs", "uri": "gs://exports/daily/*.csv"}),
    ],
}


def fresh():
    return copy.deepcopy(PAYLOAD)
