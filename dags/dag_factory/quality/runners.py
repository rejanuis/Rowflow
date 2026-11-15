"""Connect a check target to a real system. Airflow hooks are imported lazily (worker side)."""
from __future__ import annotations

from ..storage import list_objects


class BigQueryRunner:
    def __init__(self, target: dict):
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
        self.hook = BigQueryHook(gcp_conn_id=target.get("conn_id") or "google_cloud_default", use_legacy_sql=False)

    def first(self, sql: str):
        rows = list(self.hook.get_client(project_id=self.hook.project_id).query(sql).result())
        return tuple(rows[0].values()) if rows else None


class PostgresRunner:
    def __init__(self, target: dict):
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        self.hook = PostgresHook(postgres_conn_id=target["conn_id"])

    def first(self, sql: str):
        return self.hook.get_first(sql)


class FileRunner:
    def __init__(self, target: dict):
        self.target = target

    def files(self):
        t = self.target
        return list_objects(t["type"], t["bucket"], t["patterns"], t["conn_id"])


def get_runner(target: dict):
    kind = target["type"]
    if kind == "bigquery":
        return BigQueryRunner(target)
    if kind == "postgres":
        return PostgresRunner(target)
    return FileRunner(target)
