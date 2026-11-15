-- Removes task_config.task_type and the task_type_catalog table. Every task is then described by
-- source_type + sink_type only. Run after 004 (or after 004's changes are otherwise in place), then re-run
-- sql/003_views.sql and trigger metadata_sync. Fresh installs do not need this file.
-- Legacy rows (gcs_to_bq, bq_to_bq, pg_to_bq, bq_to_files) are converted first; nothing changes in how they run,
-- except that pg_to_bq's staging_bucket / staging_prefix move to staging_config and the staged files are named
-- <task_id>/part-*.json instead of <task_id>_*.json.
BEGIN;

DROP VIEW IF EXISTS v_dag_metadata, v_active_check, v_active_dependency, v_active_task;
ALTER TABLE task_config DROP CONSTRAINT IF EXISTS task_config_route_chk;   -- from 004: no longer true while converting

UPDATE task_config SET source_type='gcs',      sink_type='bigquery' WHERE task_type='gcs_to_bq';
UPDATE task_config SET source_type='bigquery', sink_type='bigquery' WHERE task_type='bq_to_bq';
UPDATE task_config SET source_type='bigquery', sink_type='gcs'      WHERE task_type='bq_to_files';
UPDATE task_config SET source_type='postgres', sink_type='bigquery',
       staging_config = jsonb_build_object('uri', 'gs://' || (source_config->>'staging_bucket') || '/' ||
                        COALESCE(source_config->>'staging_prefix', 'staging/airflow'), 'format', 'json'),
       source_config  = source_config - 'staging_bucket' - 'staging_prefix'
 WHERE task_type='pg_to_bq';

-- fails (and rolls everything back) if a row still has no source / sink, e.g. an unknown task_type
ALTER TABLE task_config
  ALTER COLUMN source_type SET NOT NULL,
  ALTER COLUMN sink_type   SET NOT NULL,
  DROP COLUMN task_type;
DROP TABLE task_type_catalog;

COMMIT;
