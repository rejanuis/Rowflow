-- Upgrade an existing config database (created with the old 001_schema.sql) to:
--   1. free source/sink composition   (task_config.source_type / sink_type / staging_config)
--   2. quality monitoring             (quality_check_config)
-- Fresh installs do not need this file: sql/001_schema.sql already contains it.
-- Existing rows keep working: legacy task_type values (gcs_to_bq, bq_to_bq, pg_to_bq, bq_to_files) are
-- translated by the generator. Run this file, then re-run sql/003_views.sql, then trigger metadata_sync.
BEGIN;

INSERT INTO task_type_catalog(task_type, source_type, sink_type) VALUES ('transfer','*','*')
  ON CONFLICT DO NOTHING;

ALTER TABLE task_config
  ALTER COLUMN task_type SET DEFAULT 'transfer',
  ADD COLUMN source_type    TEXT,
  ADD COLUMN sink_type      TEXT,
  ADD COLUMN staging_config JSONB NOT NULL DEFAULT '{}',
  ADD CONSTRAINT task_config_route_chk
      CHECK ((task_type = 'transfer') = (source_type IS NOT NULL AND sink_type IS NOT NULL));

CREATE TABLE connector_catalog (
  system       TEXT NOT NULL,
  role         TEXT NOT NULL CHECK (role IN ('source','sink')),
  kind         TEXT NOT NULL CHECK (kind IN ('database','files')),
  description  TEXT,
  config_schema JSONB NOT NULL DEFAULT '{}',
  PRIMARY KEY (system, role)
);
INSERT INTO connector_catalog(system, role, kind, description) VALUES
 ('postgres','source','database','Read a Postgres query or table'),
 ('postgres','sink','database','Load files into an existing Postgres table'),
 ('bigquery','source','database','Read a BigQuery table or query result'),
 ('bigquery','sink','database','Write into a BigQuery table'),
 ('gcs','source','files','Read files from Google Cloud Storage'),
 ('gcs','sink','files','Write files to Google Cloud Storage'),
 ('s3','source','files','Read files from Amazon S3'),
 ('s3','sink','files','Write files to Amazon S3');

CREATE TABLE quality_check_config (
  dag_id     TEXT NOT NULL REFERENCES dag_config ON DELETE CASCADE,
  check_id   TEXT NOT NULL CHECK (check_id ~ '^[A-Za-z0-9_.-]{1,250}$'),
  scope      TEXT NOT NULL CHECK (scope IN ('task','group','dag')),
  task_id    TEXT,
  group_id   TEXT,
  check_type TEXT NOT NULL,
  params     JSONB NOT NULL DEFAULT '{}',
  target     JSONB,
  on_fail    TEXT NOT NULL DEFAULT 'fail' CHECK (on_fail IN ('fail','warn')),
  blocking   BOOLEAN NOT NULL DEFAULT FALSE,
  is_active  BOOLEAN NOT NULL DEFAULT TRUE,
  PRIMARY KEY (dag_id, check_id),
  FOREIGN KEY (dag_id, task_id)  REFERENCES task_config (dag_id, task_id) ON DELETE CASCADE,
  FOREIGN KEY (dag_id, group_id) REFERENCES task_group_config (dag_id, group_id) ON DELETE CASCADE,
  CHECK ((scope = 'task'  AND task_id IS NOT NULL AND group_id IS NULL)
      OR (scope = 'group' AND group_id IS NOT NULL AND task_id IS NULL)
      OR (scope = 'dag'   AND task_id IS NULL AND group_id IS NULL)),
  CHECK (scope = 'task' OR NOT blocking)
);
CREATE TRIGGER t_qc AFTER INSERT OR UPDATE OR DELETE ON quality_check_config
  FOR EACH ROW EXECUTE FUNCTION touch_dag();
CREATE INDEX ON quality_check_config (dag_id);

COMMIT;

-- Optional, later: convert legacy rows to the free model (the generator does not require it).
--   UPDATE task_config SET task_type='transfer', source_type='gcs',      sink_type='bigquery' WHERE task_type='gcs_to_bq';
--   UPDATE task_config SET task_type='transfer', source_type='bigquery', sink_type='bigquery' WHERE task_type='bq_to_bq';
--   UPDATE task_config SET task_type='transfer', source_type='bigquery', sink_type='gcs'      WHERE task_type='bq_to_files';
--   UPDATE task_config SET task_type='transfer', source_type='postgres', sink_type='bigquery',
--          staging_config = jsonb_build_object('uri', 'gs://' || (source_config->>'staging_bucket') || '/' ||
--                           COALESCE(source_config->>'staging_prefix','staging/airflow'), 'format', 'json')
--    WHERE task_type='pg_to_bq';
