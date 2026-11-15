# Examples

Copy-paste SQL for every connector combination and for task dependencies. Both files run on a fresh config database (after `sql/001_schema.sql` and `sql/003_views.sql`) and are tested: `tests/test_examples.py` loads them into Postgres, validates every DAG and builds it in Airflow.

```bash
docker compose exec -T configdb psql -U postgres -d config < examples/connectors.sql
docker compose exec -T configdb psql -U postgres -d config < examples/dependencies.sql
```

Replace the connection ids, buckets and tables with your own. See [connectors/README.md](../dags/dag_factory/connectors/README.md) for every setting.

## `connectors.sql`: 16 DAGs, one task each

| Source ↓ / Sink → | `postgres` | `bigquery` | `gcs` | `s3` |
|---|---|---|---|---|
| **`postgres`** | extract, load (staging) | extract, load (staging on `gs://`) | extract | extract |
| **`bigquery`** | extract, load (staging on `gs://`) | one query job | extract | extract, copy (staging on `gs://`) |
| **`gcs`** | load | load | copy | copy |
| **`s3`** | load | copy, load (staging on `gs://`) | copy | copy |

*Staging* = `task_config.staging_config`, for example `{"uri": "gs://my-staging/airflow"}`. Cells without it need none. The DAG ids are `ex_<source>_to_<sink>`.

The shortest example, Postgres to S3:

```sql
INSERT INTO task_config(dag_id, task_id, source_type, sink_type, source_config, sink_config) VALUES
 ('ex_postgres_to_s3', 'export_orders', 'postgres', 's3',
  '{"conn_id": "pg_crm", "table": "public.orders"}',
  '{"uri": "s3://my-lake/orders/", "format": "parquet"}');
```

## `dependencies.sql`: several upstream and downstream tasks

Dependencies live in two tables:

| Table | Edge | Rows |
|---|---|---|
| `task_dependency` | task → task | one row per edge |
| `group_dependency` | group → group, group → task, task → group | one row per edge, however many tasks the group holds |

```sql
-- task -> task: list the edges (fan-in: report waits for two tasks)
INSERT INTO task_dependency(dag_id, upstream, downstream) VALUES
 ('d', 'mart_sales', 'report'), ('d', 'mart_inventory', 'report');

-- group -> group: every task of ingest before any task of mart, in ONE row
INSERT INTO group_dependency(dag_id, upstream_group, downstream_group) VALUES ('d', 'ingest', 'mart');

-- group -> task and task -> group
INSERT INTO group_dependency(dag_id, upstream_group, downstream_task) VALUES ('d', 'mart', 'report');
INSERT INTO group_dependency(dag_id, upstream_task, downstream_group) VALUES ('d', 'report', 'archive');
```

A group edge links the **last** tasks of the upstream group to the **first** tasks of the downstream group, and nested groups count as part of their parent. When the upstream group has quality checks, its quality gate is one of those last tasks, so the downstream group also waits for the checks.

The database rejects duplicate edges, unknown groups and tasks, and an edge with no group end (use `task_dependency`) when you insert them. A **cycle** is accepted by the insert and rejected by the sync job (the DAG keeps its last valid version and the reason is written to `sync_log`).
