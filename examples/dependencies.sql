-- Task dependencies. Load after sql/001_schema.sql and sql/003_views.sql:   psql < examples/dependencies.sql
--
--   group ingest                         group mart
--   [ingest_orders]    --\             /--> [mart_sales] -------\
--   [ingest_customers] ---+-- group --+                          +--> [report]
--   [ingest_products]  --/  dependency \--> [mart_inventory] ---/
--
-- Two tables hold dependencies:
--   task_dependency   task -> task            one row per edge
--   group_dependency  an edge with at least one group end: group -> group, group -> task, task -> group

INSERT INTO dag_config(dag_id, team_name, project_name, schedule)
VALUES ('ex_dependencies', 'examples', 'dependencies', '@daily');

INSERT INTO task_group_config(dag_id, group_id) VALUES ('ex_dependencies', 'ingest'), ('ex_dependencies', 'mart');

INSERT INTO task_config(dag_id, task_id, group_id, source_type, sink_type, source_config, sink_config) VALUES
 ('ex_dependencies', 'ingest_orders',    'ingest', 'gcs', 'bigquery', '{"uri": "gs://my-raw/orders/*.csv"}',    '{"table": "my-proj.raw.orders"}'),
 ('ex_dependencies', 'ingest_customers', 'ingest', 'gcs', 'bigquery', '{"uri": "gs://my-raw/customers/*.csv"}', '{"table": "my-proj.raw.customers"}'),
 ('ex_dependencies', 'ingest_products',  'ingest', 'gcs', 'bigquery', '{"uri": "gs://my-raw/products/*.csv"}',  '{"table": "my-proj.raw.products"}'),
 ('ex_dependencies', 'mart_sales',       'mart', 'bigquery', 'bigquery', '{"sql": "select 1"}', '{"table": "my-proj.mart.sales"}'),
 ('ex_dependencies', 'mart_inventory',   'mart', 'bigquery', 'bigquery', '{"sql": "select 1"}', '{"table": "my-proj.mart.inventory"}'),
 ('ex_dependencies', 'report',           NULL,   'bigquery', 'gcs',      '{"table": "my-proj.mart.sales"}', '{"uri": "gs://my-exports/report/*.csv"}');

-- 1. Task -> task: list the edges (upstream -> downstream). Fan-in: report waits for two tasks.
INSERT INTO task_dependency(dag_id, upstream, downstream) VALUES
 ('ex_dependencies', 'mart_sales',     'report'),
 ('ex_dependencies', 'mart_inventory', 'report');

-- 2. Group -> group: every task of ingest runs before any task of mart. One row, however many tasks.
--    If the groups have quality checks, mart also waits for the ingest quality gate.
INSERT INTO group_dependency(dag_id, upstream_group, downstream_group) VALUES ('ex_dependencies', 'ingest', 'mart');

-- 3. The other two forms:
-- INSERT INTO group_dependency(dag_id, upstream_group, downstream_task) VALUES ('d', 'mart', 'report');   -- group -> task
-- INSERT INTO group_dependency(dag_id, upstream_task, downstream_group) VALUES ('d', 'report', 'archive'); -- task -> group

-- 4. Without groups: every task of one set before every task of another, in one statement
-- INSERT INTO task_dependency(dag_id, upstream, downstream)
-- SELECT 'd', u, d FROM unnest(ARRAY['ingest_orders', 'ingest_customers']) AS u,
--                       unnest(ARRAY['mart_sales', 'mart_inventory'])      AS d;
