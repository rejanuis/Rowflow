<div align="center">

# Rowflow 🚀

**Define it in Postgres. Airflow builds the DAGs. You never touch a file.**

<img src="image.png" alt="Rowflow overview" width="820">

[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Airflow 3](https://img.shields.io/badge/Airflow-3.x-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Postgres](https://img.shields.io/badge/Postgres-config%20store-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-metadata%20cache-DC382D?logo=redis&logoColor=white)](https://redis.io/)
![Status: alpha](https://img.shields.io/badge/status-alpha-orange)
[![Stars](https://img.shields.io/github/stars/<your-user>/rowflow?style=social)](https://github.com/<your-user>/rowflow)

[Quick start](#-quick-start) · [Interactive ERD](docs/erd.html) · [Connectors](dags/dag_factory/connectors/README.md) · [Quality checks](dags/dag_factory/quality/README.md) · [Architecture](docs/ARCHITECTURE.md) · [Docs](#-documentation-guides)

</div>

---

Rowflow is a metadata-driven orchestration framework that stores your entire ETL topology (DAGs, task groups, tasks, and upstream/downstream dependencies) as **rows in PostgreSQL**. Apache Airflow renders and runs them dynamically. Say goodbye to managing thousands of static Python DAG files.

## 🤔 Why Rowflow?

Once you have hundreds of similar pipelines, hand-written DAG files become copy-paste, slow reviews and risky deploys.

<table>
<tr><th>Before: one Python file per pipeline</th><th>After: a few rows</th></tr>
<tr><td>

```python
with DAG("sales_daily", schedule="0 2 * * *",
         start_date=datetime(2026, 1, 1)) as dag:
    orders = GCSToBigQueryOperator(
        task_id="orders_gcs", bucket="raw",
        source_objects=["orders/*.csv"], ...)
    mart = BigQueryInsertJobOperator(
        task_id="daily_mart", configuration={...})
    orders >> mart
# ...then 999 more files
```

</td><td>

```sql
INSERT INTO task_config(dag_id, task_id,
   source_type, sink_type, source_config, sink_config) VALUES
 ('sales_daily','orders_gcs','gcs','bigquery',
  '{"bucket":"raw","objects":["orders/*.csv"]}',
  '{"table":"proj.raw.orders"}'),
 ('sales_daily','daily_mart','bigquery','bigquery',
  '{"sql":"select ..."}',
  '{"table":"proj.mart.daily"}');
INSERT INTO task_dependency VALUES
 ('sales_daily','orders_gcs','daily_mart');
```

</td></tr>
</table>

Change a schedule, add a task or rewire a dependency with an `UPDATE`, not a code release. Because pipelines are data, a UI or API can create them too (planned, see the roadmap).

## ✨ Highlights

| | |
|---|---|
| 🗄️ **Config as data** | DAGs, nested task groups, tasks and dependencies in Postgres, with an [interactive ERD](docs/erd.html) |
| 🧩 **Any source, any sink** | Pick Postgres, BigQuery, GCS or S3 on each side. The planner chains extract / copy / load steps. [Add a connector](#-add-your-own-connector) in one file |
| 🛡️ **Quality gates** | Row count, nulls, uniqueness, freshness, custom SQL and file checks run in a gate at the end of each task group and of the DAG |
| 🔁 **Dynamic task mapping** | A JSON list in the config becomes one task instance per entry |
| ✅ **Validated before it goes live** | Cycles, unknown tasks, missing or malformed settings are caught at sync time; a bad DAG keeps its last good version |
| ⚡ **A cache between DB and Airflow** | The generator reads Redis only and never touches your config database, so a DB hiccup can’t break DAG parsing |
| 🔄 **A sync you control** | An Airflow DAG: every 3 hours, or one click in the UI, with dry-run and single-DAG options |
| 🔒 **Secure by default** | TLS reverse proxy, real user login, random secrets, no port 8080 |

## 🏗️ Architecture & How It Works

```mermaid
flowchart LR
  A[("Postgres<br/>config tables")] --> V["v_dag_metadata<br/>view"]
  V --> S{{"metadata_sync DAG<br/>validate + delta write"}}
  S --> R[("Redis<br/>metadata-cache")]
  R --> G["dynamic_dag_generator.py<br/>single file"]
  G --> T["connectors/<br/>any source to any sink"]
  G --> Q["quality/<br/>gate tasks"]
  G --> AF["Airflow 3<br/>DAGs, groups, tasks"]
```

- The **config DB** holds your pipeline definitions. The view `v_dag_metadata` returns one ready-to-use row per DAG.
- The **`metadata_sync` DAG** validates every DAG (cycles, unknown tasks, missing settings), then writes only the changed ones to the **metadata-cache** (Redis). A bad config keeps its last good version.
- The **single generator file** reads only the cache, never the database, and builds all DAGs, task groups and tasks. Operators come from the connectors, and quality gates from the quality package.
- Airflow’s own metastore is filled by Airflow itself when it parses the generator. Never write to it directly.
- Access is through an **nginx TLS proxy on port 8443**; Airflow no longer uses port 8080.

Design decisions and failure modes: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## 👀 See it in action

The two tasks and one dependency above become this DAG after the next sync:

```mermaid
flowchart LR
  orders_gcs["orders_gcs<br/>GCS → BigQuery"] --> daily_mart["daily_mart<br/>BigQuery → BigQuery"]
```

The bundled sample (`sql/002_sample_data.sql`) also shows nested task groups, a Postgres extract-and-load pair, and dynamic task mapping.

## ⚡ Quick start

You need Docker Compose 2.24.4 or newer, `bash` and `openssl`. Replace `<your-user>` with the repository owner.

```bash
git clone https://github.com/<your-user>/rowflow.git && cd rowflow
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/stable/docker-compose.yaml'
bash scripts/setup_security.sh                       # random secrets + dev TLS certificate

docker compose up -d configdb
for f in 001_schema 002_sample_data 003_views; do
  docker compose exec -T configdb psql -U postgres -d config < sql/$f.sql
done

docker compose up airflow-init
docker compose run --rm airflow-scheduler airflow fab-db migrate
docker compose up -d
docker compose exec airflow-apiserver airflow users create \
  --username admin --firstname Admin --lastname User --role Admin --email you@example.com
```

Open **https://localhost:8443**, log in, unpause and trigger **`metadata_sync`**, and the `sales_daily` DAG appears about a minute later. Every step, with troubleshooting, is in [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md).

## 🧰 Sources and sinks

Set `source_type` and `sink_type` on a task: any pair from `postgres`, `bigquery`, `gcs`, `s3` works (16 combinations).

```sql
INSERT INTO task_config(dag_id, task_id, source_type, sink_type, source_config, sink_config) VALUES
 ('sales_daily','orders_to_s3','postgres','s3','{"conn_id":"pg_crm","sql":"select * from orders"}','{"uri":"s3://lake/orders/","format":"parquet"}'),
 ('sales_daily','orders_back', 's3','postgres','{"uri":"s3://lake/orders/*.parquet"}','{"conn_id":"pg_crm","table":"public.orders_copy"}');
```

| Route | Steps built |
|---|---|
| database → files (`postgres`/`bigquery` → `gcs`/`s3`) | extract into the files |
| files → database | load from the files |
| database → database | extract to a staging area, then load |
| files → files | copy |
| bigquery → bigquery | one query job |

Details, every setting, the staging area and BigQuery/S3 bridging: [connectors/README.md](dags/dag_factory/connectors/README.md). Runnable SQL for all 16 combinations and for task dependencies: [examples/](examples/README.md). To upgrade a database that still has the old `task_type` column, see [OPERATIONS](docs/OPERATIONS.md#upgrading-an-existing-installation). Dynamic task mapping (a `mapping` list = one task instance per entry) works for single-step routes.

## 🛡️ Quality monitoring

Add rows to `quality_check_config`. Where checks exist, a gate task becomes the last task of the task group and of the DAG, so neither is marked successful while a blocking check fails. A check can also run right after its task (`blocking`), so downstream tasks wait for it.

```sql
INSERT INTO quality_check_config(dag_id, check_id, scope, task_id, check_type, params, blocking) VALUES
 ('sales_daily','orders_not_empty','task','orders_gcs','row_count','{"min_rows":1}', TRUE);
```

Check types, scopes and failure policy (`fail` / `warn`): [quality/README.md](dags/dag_factory/quality/README.md).

## 🧩 Add your own connector

```
dags/dag_factory/connectors/my_system.py     # defines SOURCE and/or SINK (an Endpoint)
```

Modules are discovered automatically and combine with every existing connector, so one file gives you routes to and from all other systems. Step by step: [connectors/README.md](dags/dag_factory/connectors/README.md#add-a-connector).

## 🗺️ Data model

Nine tables and one read-model view. **[Explore the interactive ERD](docs/erd.html)**: click a table to see how it connects. (To host it, enable GitHub Pages for the `/docs` folder.)

```mermaid
erDiagram
  connector_catalog ||--o{ task_config : "source / sink (logical link)"
  dag_config ||--o{ quality_check_config : "quality checks"
  task_config ||--o{ quality_check_config : "checked by"
  task_group_config ||--o{ quality_check_config : "group gate"
  dag_config ||--o{ task_group_config : has
  dag_config ||--o{ task_config : has
  task_group_config ||--o{ task_group_config : "parent_group"
  task_group_config ||--o{ task_config : contains
  task_config ||--o{ task_dependency : upstream
  task_config ||--o{ task_dependency : downstream
  task_group_config ||--o{ group_dependency : "upstream / downstream group"
  task_config ||--o{ group_dependency : "upstream / downstream task"
  dag_config ||--o{ dag_config_history : snapshots
  dag_config ||--o{ sync_log : logs
```

UI mapping planned for Phase 2: `project_name / team_name` → `dag_config`, `etl_name` → `task_config.task_id`, upstream/downstream → `task_dependency` (task to task) and `group_dependency` (group to group, group to task, task to group).

## 🔒 Secure by default

Airflow listens on an internal port only. nginx terminates TLS on 8443 and is the only published port. Login uses Airflow’s FAB auth manager with roles; secrets are random per install; the worker-only Execution API is blocked from outside; login endpoints are rate limited. Details and a checklist: [docs/SECURITY.md](docs/SECURITY.md).

## 🆚 How it compares

| | Hand-written DAG files | File-based generators (YAML/JSON, e.g. dag-factory) | **Rowflow** |
|---|---|---|---|
| Where pipelines are defined | Python in Git | YAML/JSON in Git | **Rows in Postgres** |
| Change without a code deploy | No | No (still a file deploy) | **Yes** |
| Ready for a UI or API to edit | No | Awkward | **Yes (tables + view)** |
| Validation before publishing | Your tests | Varies | **Built in; keeps last good version** |
| DB access during DAG parsing | n/a | n/a | **None (reads the cache)** |
| Moving parts | Fewest | Few | **More: Postgres + Redis + sync DAG** |

## 🤷 When not to use it

- You have a handful of DAGs: plain Python is simpler.
- Every pipeline change must go through Git pull request review: config in a database has a weaker review trail (a history table is kept, but it is not a code review).
- You can’t run Redis reliably: the generator depends on the cache.

## 🗂️ Project layout

```
docker-compose.security.yaml      override for the official Airflow compose (port, TLS proxy, auth, secrets)
.env.example                      template; scripts/setup_security.sh creates the real .env
config/webserver_config.py        login settings (FAB auth manager)
security/nginx/airflow.conf       TLS reverse proxy config
scripts/setup_security.sh         generates secrets + dev TLS certificate
sql/001_schema.sql                tables
sql/migrations/                   upgrade scripts for existing databases
sql/002_sample_data.sql           sample pipeline (sales_daily)
sql/003_views.sql                 v_dag_metadata (read model for the sync)
dags/metadata_sync_dag.py         the sync DAG (every 3h + manual trigger)
dags/dynamic_dag_generator.py     single file: builds DAGs/groups/tasks from the cache
dags/dag_factory/connectors/      one file per system (postgres, bigquery, gcs, s3) + the source/sink planner
dags/dag_factory/quality/         quality check types, gate logic
dags/dag_factory/runtime.py       worker-side steps: file copy, files -> Postgres
dags/dag_factory/validation.py    shared validation (pure Python)
dags/dag_factory/metadata_sync.py sync logic
dags/.airflowignore               tells Airflow not to scan dag_factory/ as DAG files
tests/                            pytest tests (validation, routes, quality checks; generator with real Airflow; Postgres loads)
sync/sync_metadata_cache.py       command-line version of the sync (fallback)
docs/                             guides, architecture notes and the interactive ERD
```

## 📚 Documentation Guides

| Read this | When |
|---|---|
| [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md) | First install: step by step, from zero to a running, secured Airflow |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Daily use: start/stop, add or change pipelines, manual sync, troubleshooting, scaling |
| [docs/SECURITY.md](docs/SECURITY.md) | Login, TLS, ports, secrets, users, what is not covered |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Design decisions, failure modes, how to extend |
| [docs/erd.html](docs/erd.html) | Interactive data model |

## 🔍 Status and known limits

**Alpha.** It has not run in production yet, so please report what you find.

**What is tested.** The `pytest` suite runs against Airflow 3.0.6 and 3.4.0 (the current release) with the Google, Amazon and Postgres providers, and a real Postgres:

- The SQL schema, views and constraints, including the group dependency table.
- Validation rules, the route planner for all 16 source and sink combinations, and quality-check logic (with fake database and storage clients).
- Building every example DAG in real Airflow: nested groups, dynamic mapping, task and group dependencies, quality gates and their wiring.
- The worker-side file steps: copying between GCS and S3 (against an in-memory store) and loading csv, json and parquet files into a real Postgres, including NULLs, JSON columns and an all-or-nothing truncate and load.
- The cache write logic.

**Checked by hand, not in the test suite:** the upgrade path for an existing database (migrations 004 to 006 on a database created with the first version of the schema), and secret and TLS generation.

**Not tested yet:** nothing has run against real BigQuery, GCS or S3, or inside the full Docker Compose stack. The operators are built and checked against the installed providers, but never executed. Quality checks have not run against real databases, so the SQL they send is covered only by unit tests. Other Airflow 3.x and provider versions are untested.

**Known limits**

*Data movement*
- Databases exchange data through files. Database → database and BigQuery ↔ S3 routes need a staging area (`staging_config`), and anything involving BigQuery stages on `gs://`. Staged files are not deleted, so add a lifecycle rule on the bucket.
- Staging paths use `{{ ds_nodash }}`. Check that manually triggered runs have a logical date on your Airflow version.
- GCS ↔ S3 copies pass through the worker (temporary disk and bandwidth). Copies within the same cloud are server-side.
- The Postgres sink loads into an **existing** table and matches columns by name. There is no type mapping or table creation; BigQuery uses autodetect. Empty CSV fields become NULL, and nested JSON becomes `jsonb` text. Avro is not supported for Postgres.
- No incremental loading or change capture. Put your own filter in the source SQL.
- Dynamic task mapping works only for single-step routes (not database → database, `bigquery → s3` or `s3 → bigquery`).
- Large tables: Postgres → GCS streams rows and keeps worker memory flat (4M rows peaked at 374 MB); Postgres → S3 reads the whole result into worker memory (about 1.2 GB for a million rows of 120 bytes). One extract task moves about 40 000 rows per second in a local test. Split big tables with dynamic mapping; sizing numbers and advice are in [OPERATIONS](docs/OPERATIONS.md#5c-large-tables-sizing-and-what-to-expect). Real networks and real BigQuery load times were not measured.
- No Redshift connector, and nothing based on Apache Beam or Dataflow. Transformations are SQL: in the source query, or a BigQuery → BigQuery task.
- Keep pandas and SQLAlchemy as your Airflow image ships them. On Airflow 3.0.x (SQLAlchemy 1.4), installing pandas 2.2 or 3.x broke `SqlToS3Operator` in my sandbox; Airflow 3.4.0 ships SQLAlchemy 2 and works with pandas 3.
- Hive: no direct operator. Use a BigQuery → GCS task, then a Hive external table.

*Quality monitoring*
- A gate exists only where checks are configured; results are logged and kept as XCom, with no results table or history.
- Each check is a query or a file listing against the target, so mind the cost on large tables. A check that cannot be evaluated (connection, permissions) is retried once; a check that fails is not.

*Dependencies and config*
- A cycle is accepted by the database and rejected by the sync job, which keeps the DAG's last valid version and writes the reason to `sync_log`.
- Group edges link the last tasks of one group to the first tasks of the other. A group with no tasks cannot be used in a dependency.
- Schema changes are plain SQL files in `sql/migrations/`, applied by hand. There is no migration tool.

*Scale and scope*
- A single generator file builds every DAG in a shard, so load-test before going to thousands of DAGs (see OPERATIONS, “Scaling”).
- Four systems today: Postgres, BigQuery, GCS, S3.
- Phase 2 (UI, CRUD API, monitoring agent) is not built yet.

## 🛣️ Roadmap

**Done**
- [x] Config schema, read-model view, validation, cache, sync DAG, secure Compose setup
- [x] Free source and sink composition (Postgres, BigQuery, GCS, S3), with staging and bridging handled by the planner
- [x] Quality gates at the end of each task group and of the DAG, and blocking checks after a task
- [x] Task, group and mixed dependencies
- [x] Examples for every connector combination
- [x] `pytest` suite for validation, routes, generator, SQL and worker steps

**Next: trust it**
- [ ] CI (GitHub Actions) running the tests
- [ ] Integration tests against emulators (MinIO for S3, a GCS emulator, the BigQuery emulator) and a run of the full Compose stack
- [ ] Tests on more Airflow 3.x and provider versions, and a pinned, documented version matrix
- [ ] First production pilot and a load test of the generator at scale

**Next: data movement**
- [ ] Redshift connector (load from S3 with `COPY`, read with `UNLOAD`)
- [ ] Bounded-memory Postgres → S3 extract (stream in batches instead of one pandas frame)
- [ ] Optional Dataflow / Beam step for heavy row-level transforms or very large parallel reads
- [ ] Partitioned extraction as a built-in option (split by date or key range without hand-written `mapping`)
- [ ] Create the Postgres target table from the source schema, and explicit type mapping between databases
- [ ] Automatic cleanup of staged files
- [ ] Incremental loads (watermark column) as a built-in option
- [ ] More connectors (MySQL, Snowflake, ...)

**Next: quality and operations**
- [ ] AI failure analysis with Airflow's Common AI provider: when a task fails, an agent reads the logs and posts a likely root cause in the alert (needs approval, cost and data-privacy decisions first)
- [ ] Quality results table and history (without giving DAG code access to the config database)
- [ ] Cycle check at insert time, and a migration tool for the SQL files
- [ ] Per-team permissions and an SSO example

**Phase 2**
- [ ] Web UI to build pipelines (pick source and sink, add checks and dependencies)
- [ ] CRUD API over the config tables
- [ ] AI monitoring agent for failed or unfinished DAGs

## 🤝 Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md). New connectors and check types are the easiest first contribution. If Rowflow saves you time, a ⭐ helps others find it. Please report vulnerabilities privately: [.github/SECURITY.md](.github/SECURITY.md).

## 📄 License

MIT, see [LICENSE](LICENSE). Apache Airflow, its providers, Redis, Postgres and nginx are separate projects under their own licenses; this repository only configures and uses them. Rowflow is not affiliated with or endorsed by the Apache Software Foundation.
