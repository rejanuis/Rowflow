-- One small DAG for every source -> sink combination (4 sources x 4 sinks = 16 cases).
-- Load after sql/001_schema.sql and sql/003_views.sql:   psql < examples/connectors.sql
-- Replace the connection ids, buckets and table names with your own. Every DAG has a single task.
--
-- Endpoints:  postgres | bigquery | gcs | s3.   Databases move data through files:
--   - a route that goes database -> database, or between BigQuery and S3, needs a staging area
--     (staging_config.uri, on gs:// for anything involving BigQuery).
--   - every other route needs no staging.

INSERT INTO dag_config(dag_id, team_name, project_name, schedule) VALUES
 ('ex_postgres_to_postgres', 'examples', 'postgres_to_postgres', '@daily'),
 ('ex_postgres_to_bigquery', 'examples', 'postgres_to_bigquery', '@daily'),
 ('ex_postgres_to_gcs',      'examples', 'postgres_to_gcs',      '@daily'),
 ('ex_postgres_to_s3',       'examples', 'postgres_to_s3',       '@daily'),
 ('ex_bigquery_to_postgres', 'examples', 'bigquery_to_postgres', '@daily'),
 ('ex_bigquery_to_bigquery', 'examples', 'bigquery_to_bigquery', '@daily'),
 ('ex_bigquery_to_gcs',      'examples', 'bigquery_to_gcs',      '@daily'),
 ('ex_bigquery_to_s3',       'examples', 'bigquery_to_s3',       '@daily'),
 ('ex_gcs_to_postgres',      'examples', 'gcs_to_postgres',      '@daily'),
 ('ex_gcs_to_bigquery',      'examples', 'gcs_to_bigquery',      '@daily'),
 ('ex_gcs_to_gcs',           'examples', 'gcs_to_gcs',           '@daily'),
 ('ex_gcs_to_s3',            'examples', 'gcs_to_s3',            '@daily'),
 ('ex_s3_to_postgres',       'examples', 's3_to_postgres',       '@daily'),
 ('ex_s3_to_bigquery',       'examples', 's3_to_bigquery',       '@daily'),
 ('ex_s3_to_gcs',            'examples', 's3_to_gcs',            '@daily'),
 ('ex_s3_to_s3',             'examples', 's3_to_s3',             '@daily');

INSERT INTO task_config(dag_id, task_id, source_type, sink_type, source_config, sink_config, staging_config) VALUES

-- ===== source: Postgres =====
-- Postgres -> Postgres: extract to files, then COPY into the target table (staging needed; s3:// works too)
('ex_postgres_to_postgres', 'copy_orders', 'postgres', 'postgres',
 '{"conn_id": "pg_crm", "table": "public.orders"}',
 '{"conn_id": "pg_dwh", "table": "public.orders_copy", "write_mode": "truncate"}',
 '{"uri": "gs://my-staging/airflow"}'),

-- Postgres -> BigQuery (staging needed, on gs://)
('ex_postgres_to_bigquery', 'load_orders', 'postgres', 'bigquery',
 '{"conn_id": "pg_crm", "sql": "select * from orders where created_at >= current_date - 1"}',
 '{"table": "my-proj.raw.orders", "write_disposition": "WRITE_APPEND"}',
 '{"uri": "gs://my-staging/airflow"}'),

-- Postgres -> GCS files
('ex_postgres_to_gcs', 'export_orders', 'postgres', 'gcs',
 '{"conn_id": "pg_crm", "table": "public.orders"}',
 '{"uri": "gs://my-lake/orders/", "format": "parquet"}',
 '{}'),

-- Postgres -> S3 files
('ex_postgres_to_s3', 'export_orders', 'postgres', 's3',
 '{"conn_id": "pg_crm", "table": "public.orders"}',
 '{"uri": "s3://my-lake/orders/", "format": "parquet"}',
 '{}'),

-- ===== source: BigQuery =====
-- BigQuery -> Postgres (staging needed, on gs://). The target table must already exist.
('ex_bigquery_to_postgres', 'publish_mart', 'bigquery', 'postgres',
 '{"table": "my-proj.mart.daily_sales"}',
 '{"conn_id": "pg_dwh", "table": "public.daily_sales", "write_mode": "truncate"}',
 '{"uri": "gs://my-staging/airflow"}'),

-- BigQuery -> BigQuery: a single query job, no staging
('ex_bigquery_to_bigquery', 'build_mart', 'bigquery', 'bigquery',
 '{"sql": "select order_date, sum(amount) as amount from `my-proj.raw.orders` group by order_date"}',
 '{"table": "my-proj.mart.daily_sales"}',
 '{}'),

-- BigQuery -> GCS files
('ex_bigquery_to_gcs', 'export_mart', 'bigquery', 'gcs',
 '{"table": "my-proj.mart.daily_sales"}',
 '{"uri": "gs://my-exports/daily_sales/*.csv", "format": "csv"}',
 '{}'),

-- BigQuery -> S3 files: BigQuery exports to GCS first, then the files are copied to S3 (staging needed)
('ex_bigquery_to_s3', 'export_mart', 'bigquery', 's3',
 '{"table": "my-proj.mart.daily_sales"}',
 '{"uri": "s3://my-exports/daily_sales/", "format": "csv"}',
 '{"uri": "gs://my-staging/airflow"}'),

-- ===== source: GCS files =====
-- GCS -> Postgres (csv, json lines or parquet; the target table must already exist)
('ex_gcs_to_postgres', 'load_orders', 'gcs', 'postgres',
 '{"uri": "gs://my-raw/orders/*.csv"}',
 '{"conn_id": "pg_dwh", "table": "public.orders"}',
 '{}'),

-- GCS -> BigQuery
('ex_gcs_to_bigquery', 'load_orders', 'gcs', 'bigquery',
 '{"uri": "gs://my-raw/orders/*.parquet"}',
 '{"table": "my-proj.raw.orders"}',
 '{}'),

-- GCS -> GCS: copy files (sub-folders are kept)
('ex_gcs_to_gcs', 'archive_orders', 'gcs', 'gcs',
 '{"uri": "gs://my-raw/orders/*.csv"}',
 '{"uri": "gs://my-archive/orders/"}',
 '{}'),

-- GCS -> S3: copy files
('ex_gcs_to_s3', 'replicate_orders', 'gcs', 's3',
 '{"uri": "gs://my-raw/orders/*.csv"}',
 '{"uri": "s3://my-replica/orders/"}',
 '{}'),

-- ===== source: S3 files =====
-- S3 -> Postgres
('ex_s3_to_postgres', 'load_orders', 's3', 'postgres',
 '{"uri": "s3://my-raw/orders/*.parquet"}',
 '{"conn_id": "pg_dwh", "table": "public.orders"}',
 '{}'),

-- S3 -> BigQuery: files are copied to GCS first, then loaded (staging needed)
('ex_s3_to_bigquery', 'load_orders', 's3', 'bigquery',
 '{"uri": "s3://my-raw/orders/*.parquet"}',
 '{"table": "my-proj.raw.orders"}',
 '{"uri": "gs://my-staging/airflow"}'),

-- S3 -> GCS: copy files
('ex_s3_to_gcs', 'replicate_orders', 's3', 'gcs',
 '{"uri": "s3://my-raw/orders/*.csv"}',
 '{"uri": "gs://my-replica/orders/"}',
 '{}'),

-- S3 -> S3: copy files
('ex_s3_to_s3', 'archive_orders', 's3', 's3',
 '{"uri": "s3://my-raw/orders/*.csv"}',
 '{"uri": "s3://my-archive/orders/"}',
 '{}');
