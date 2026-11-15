# Connectors: pick any source and any sink

A task says **where data comes from** (`source_type`) and **where it goes** (`sink_type`). Any source can be combined with any sink; the planner (`compose.py`) works out the steps.

| System | As source | As sink | Kind |
|---|---|---|---|
| `postgres` | query or table | load into an existing table | database |
| `bigquery` | table or query | table | database |
| `gcs` | files | files | files |
| `s3` | files | files | files |

```sql
-- Postgres -> S3 files            -- S3 files -> Postgres            -- Postgres -> GCS files
INSERT INTO task_config(dag_id, task_id, source_type, sink_type, source_config, sink_config) VALUES
 ('d','pg_to_s3','postgres','s3','{"conn_id":"pg","sql":"select * from orders"}','{"uri":"s3://lake/orders/","format":"parquet"}'),
 ('d','s3_to_pg','s3','postgres','{"uri":"s3://lake/orders/*.parquet"}','{"conn_id":"pg","table":"public.orders","write_mode":"truncate"}'),
 ('d','pg_to_gcs','postgres','gcs','{"conn_id":"pg","table":"customers"}','{"uri":"gs://exports/customers/","format":"csv"}');
```

## How a route is built

Databases cannot hand rows to each other directly, so data passes through **files**. A files connector *is* a file location.

| Source → sink | Steps |
|---|---|
| database → files | `extract` into the sink location |
| files → database | `load` from the source location |
| database → database | `extract` into the **staging area**, then `load` from it |
| files → files | `copy` |
| bigquery → bigquery | one query job (`query`), no staging |

BigQuery reads and writes files in GCS only. When that does not match the other side, the planner adds a `copy` step through a GCS staging area: `bigquery → s3` is `extract` + `copy`, `s3 → bigquery` is `copy` + `load`. Routes with more than one step become a task group; only single-step routes support dynamic `mapping`.

### Staging area (`task_config.staging_config`)

Needed only by multi-step routes. `{"uri": "gs://bucket/path", "format": "parquet", "conn_id": "..."}`. Files land in `<uri>/<ds_nodash>/<task_id>/part-*.<format>`. It must be on a medium both sides support (anything involving BigQuery needs `gs://`). `format` defaults to `parquet` and only matters for database → database; otherwise the staged files keep the format of the files being moved. Staged files are not deleted: put a lifecycle rule on the bucket.

## Settings

`source_config` / `sink_config` are JSON. **Bold** = required.

| System | source_config | sink_config |
|---|---|---|
| `postgres` | **conn_id**, **sql** *or* **table** | **conn_id**, **table** (`[schema.]table`, must exist; columns matched by name), write_mode (`append` default, `truncate`), chunk_rows |
| `bigquery` | **sql** *or* **table**, temp_table (needed with `sql` unless the sink is BigQuery), conn_id | **table** (`project.dataset.table`), write_disposition, create_disposition, autodetect, conn_id |
| `gcs` / `s3` | **uri** (`gs://bucket/path/*.csv`, `s3://...`) *or* **bucket** + **objects** (list of keys, prefixes or wildcards); format, skip_leading_rows, conn_id | **uri** *or* **bucket** + prefix; format, conn_id |

- `format`: `csv` (default), `json` (newline-delimited), `parquet`, `avro`; inferred from the file extension; BigQuery-style names (`NEWLINE_DELIMITED_JSON`, `PARQUET`) still work. Postgres reads and writes `csv`, `json` and `parquet` only.
- A sink `uri` ending in `/` writes `part-*.<format>` files into that folder. For files → files, the sink folder is the part of the `uri` up to the last `/`, and file names and sub-folders are kept.
- `conn_id` of a file location is the Google Cloud connection (default `google_cloud_default`) or AWS connection (default `aws_default`).
- Postgres sink: all files load in **one transaction**, so `truncate` + load is all-or-nothing. Empty CSV fields become NULL; nested JSON becomes `jsonb` text.

## Legacy task types

Rows with `task_type` = `gcs_to_bq`, `bq_to_bq`, `pg_to_bq` or `bq_to_files` keep working unchanged (`legacy.py` translates them; `pg_to_bq`'s `staging_bucket` / `staging_prefix` become a JSON staging area). New rows leave `task_type` at its default `transfer`.

## Add a connector

Create `connectors/<system>.py` that defines `SOURCE` and/or `SINK` (`Endpoint`, see `base.py`). It is discovered automatically.

- **database**: set `mediums` (file media it reads/writes natively) and `extract(task_id, cfg, dest)` (source) or `load(task_id, src, cfg)` (sink). Both return `Action`s whose `build()` imports the operator lazily.
- **files**: provide `location(cfg)` returning a `FileLocation`. Server-side work for a new medium goes into `storage.py` and `runtime.copy_objects`.
- Keep module-level imports free of Airflow (validation and the sync job import this package), add a row to `connector_catalog`, document the settings.
