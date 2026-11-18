INSERT INTO dag_config(dag_id,team_name,project_name,schedule,start_date)
VALUES ('sales_daily','data-eng','sales','0 2 * * *','2026-01-01');
INSERT INTO task_group_config VALUES ('sales_daily','ingest',NULL),('sales_daily','ingest_pg','ingest'),('sales_daily','mart',NULL);
INSERT INTO task_config(dag_id,task_id,group_id,source_type,sink_type,source_config,sink_config,staging_config,mapping,params) VALUES
-- GCS files -> BigQuery
('sales_daily','orders_gcs','ingest','gcs','bigquery','{"bucket":"raw","objects":["orders/*.csv"]}','{"table":"proj.raw.orders"}','{}',NULL,'{"retries":2}'),
-- Postgres -> BigQuery (database to database: needs a staging area in GCS)
('sales_daily','customers_pg','ingest_pg','postgres','bigquery','{"conn_id":"pg_crm","sql":"select * from customers"}','{"table":"proj.raw.customers"}','{"uri":"gs://stg/staging/airflow"}',NULL,'{}'),
-- dynamic task mapping: one task instance per entry
('sales_daily','multi_tables','ingest','gcs','bigquery','{"bucket":"raw","format":"parquet"}','{}','{}',
 '[{"source":{"objects":["a/*.parquet"]},"sink":{"table":"proj.raw.a"}},{"source":{"objects":["b/*.parquet"]},"sink":{"table":"proj.raw.b"}}]','{}'),
-- BigQuery -> BigQuery
('sales_daily','daily_mart','mart','bigquery','bigquery','{"sql":"select o.* from proj.raw.orders o join proj.raw.customers c using(customer_id)"}','{"table":"proj.mart.daily"}','{}',NULL,'{}'),
-- BigQuery -> GCS files
('sales_daily','export_csv',NULL,'bigquery','gcs','{"table":"proj.mart.daily"}','{"uri":"gs://exports/daily/*.csv"}','{}',NULL,'{}');
INSERT INTO task_dependency VALUES
('sales_daily','orders_gcs','daily_mart'),('sales_daily','customers_pg','daily_mart'),
('sales_daily','multi_tables','daily_mart'),('sales_daily','daily_mart','export_csv');

-- More combinations: every task picks its own source_type and sink_type.
INSERT INTO task_group_config VALUES ('sales_daily','lake',NULL);
INSERT INTO task_config(dag_id,task_id,group_id,source_type,sink_type,source_config,sink_config,staging_config) VALUES
-- Postgres -> S3 files
('sales_daily','orders_to_s3','lake','postgres','s3',
 '{"conn_id":"pg_crm","sql":"select * from orders"}','{"uri":"s3://lake/orders/{{ ds_nodash }}/","format":"parquet"}','{}'),
-- BigQuery -> S3 files (BigQuery can only export to GCS, so it stages there and copies)
('sales_daily','mart_to_s3','lake','bigquery','s3',
 '{"table":"proj.mart.daily"}','{"uri":"s3://lake/mart/","format":"csv"}','{"uri":"gs://stg/staging"}'),
-- S3 files -> Postgres
('sales_daily','s3_to_pg','lake','s3','postgres',
 '{"uri":"s3://lake/orders/{{ ds_nodash }}/*.parquet"}','{"conn_id":"pg_crm","table":"public.orders_copy","write_mode":"truncate"}','{}'),
-- Postgres -> GCS files
('sales_daily','customers_to_gcs','lake','postgres','gcs',
 '{"conn_id":"pg_crm","table":"customers"}','{"uri":"gs://exports/customers/","format":"parquet"}','{}');
INSERT INTO task_dependency VALUES
('sales_daily','daily_mart','mart_to_s3'),('sales_daily','orders_to_s3','s3_to_pg');

-- Group dependency: every task of group ingest (and its quality gate) runs before group mart.
INSERT INTO group_dependency(dag_id, upstream_group, downstream_group) VALUES ('sales_daily','ingest','mart');

-- Quality monitoring: gate tasks run these checks at the end of a task group and at the end of the DAG.
INSERT INTO quality_check_config(dag_id,check_id,scope,task_id,group_id,check_type,params,target,on_fail,blocking) VALUES
-- blocking: runs right after orders_gcs; daily_mart waits for it
('sales_daily','orders_not_empty','task','orders_gcs',NULL,'row_count','{"min_rows":1}',NULL,'fail',TRUE),
-- runs in the gate at the end of group ingest_pg (checks the task's sink table)
('sales_daily','customers_unique','task','customers_pg',NULL,'unique','{"columns":["customer_id"]}',NULL,'fail',FALSE),
-- group scope: explicit target, warn only
('sales_daily','mart_fresh','group',NULL,'mart','freshness','{"column":"order_ts","max_age_hours":30}','{"type":"bigquery","table":"proj.mart.daily"}','warn',FALSE),
-- file sink checked through the task
('sales_daily','lake_files','task','orders_to_s3',NULL,'files','{"min_files":1}',NULL,'fail',FALSE),
-- dag scope: runs in the very last task
('sales_daily','export_present','dag',NULL,NULL,'files','{"min_files":1}','{"type":"gcs","uri":"gs://exports/daily/*.csv"}','fail',FALSE);
