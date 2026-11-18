-- Read-model for the sync job: all joins/aggregation live here, the sync does a plain SELECT.
-- Column names of v_dag_metadata == keys of the DAG payload (what the generator and validator expect).
-- Safe to re-run: the views are dropped and recreated, so a column can be added or removed.

-- Stop with a clear message when the tables are older than this file (instead of a "column does not exist" error).
DO $$
BEGIN
  IF to_regclass('task_config') IS NULL THEN
    RAISE EXCEPTION 'Table task_config not found. Load sql/001_schema.sql first.';
  END IF;
  IF to_regclass('quality_check_config') IS NULL OR NOT EXISTS (
       SELECT 1 FROM information_schema.columns
       WHERE table_schema = current_schema() AND table_name = 'task_config' AND column_name = 'source_type') THEN
    RAISE EXCEPTION 'The tables are from an older version. Run sql/migrations/004, 005 and 006 in order, then this file '
                    '(a throw-away dev database can be recreated instead: docker compose down -v). See docs/OPERATIONS.md, "Upgrading an existing installation".';
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema = current_schema() AND table_name = 'task_config' AND column_name = 'task_type') THEN
    RAISE EXCEPTION 'task_config still has the old task_type column. Run sql/migrations/005_drop_task_type.sql and 006_group_dependency.sql, then this file.';
  END IF;
  IF to_regclass('group_dependency') IS NULL THEN
    RAISE EXCEPTION 'Table group_dependency not found. Run sql/migrations/006_group_dependency.sql, then this file.';
  END IF;
END $$;

DROP VIEW IF EXISTS v_dag_metadata;
DROP VIEW IF EXISTS v_active_check;
DROP VIEW IF EXISTS v_active_group_dependency;
DROP VIEW IF EXISTS v_active_dependency;
DROP VIEW IF EXISTS v_active_task;

CREATE VIEW v_active_task AS
SELECT t.dag_id, t.task_id, t.group_id, t.source_type, t.sink_type,
       t.source_config, t.sink_config, t.staging_config, t.mapping, t.params
FROM task_config t
WHERE t.is_active;

-- dependencies whose upstream AND downstream tasks are both active (soft-delete safe)
CREATE VIEW v_active_dependency AS
SELECT d.dag_id, d.upstream, d.downstream
FROM task_dependency d
JOIN v_active_task u ON u.dag_id = d.dag_id AND u.task_id = d.upstream
JOIN v_active_task v ON v.dag_id = d.dag_id AND v.task_id = d.downstream;

-- group-level dependencies whose task ends (if any) are active
CREATE VIEW v_active_group_dependency AS
SELECT g.dag_id, g.upstream_group, g.upstream_task, g.downstream_group, g.downstream_task
FROM group_dependency g
WHERE (g.upstream_task   IS NULL OR EXISTS (SELECT 1 FROM v_active_task t WHERE t.dag_id = g.dag_id AND t.task_id = g.upstream_task))
  AND (g.downstream_task IS NULL OR EXISTS (SELECT 1 FROM v_active_task t WHERE t.dag_id = g.dag_id AND t.task_id = g.downstream_task));

-- checks that still have something to check (a check on a deactivated task is dropped with it)
CREATE VIEW v_active_check AS
SELECT c.dag_id, c.check_id, c.scope, c.task_id, c.group_id, c.check_type,
       c.params, c.target, c.on_fail, c.blocking
FROM quality_check_config c
WHERE c.is_active
  AND (c.scope <> 'task' OR EXISTS (SELECT 1 FROM v_active_task t WHERE t.dag_id = c.dag_id AND t.task_id = c.task_id));

-- one row per active DAG, with groups / tasks / dependencies already nested as JSON
CREATE VIEW v_dag_metadata AS
SELECT
  d.dag_id,
  d.team_name,
  d.project_name,
  d.description,
  d.schedule,
  to_char(d.start_date, 'YYYY-MM-DD') AS start_date,
  d.max_active_runs,
  d.default_args,
  d.tags,
  COALESCE((SELECT jsonb_agg(jsonb_build_object('group_id', g.group_id, 'parent_group', g.parent_group)
                             ORDER BY g.group_id)
            FROM task_group_config g WHERE g.dag_id = d.dag_id), '[]'::jsonb) AS groups,
  COALESCE((SELECT jsonb_agg(jsonb_build_object(
                      'task_id', t.task_id, 'group_id', t.group_id,
                      'source_type', t.source_type, 'sink_type', t.sink_type,
                      'source_config', t.source_config, 'sink_config', t.sink_config,
                      'staging_config', t.staging_config, 'mapping', t.mapping, 'params', t.params) ORDER BY t.task_id)
            FROM v_active_task t WHERE t.dag_id = d.dag_id), '[]'::jsonb) AS tasks,
  COALESCE((SELECT jsonb_agg(jsonb_build_object('upstream', x.upstream, 'downstream', x.downstream)
                             ORDER BY x.upstream, x.downstream)
            FROM v_active_dependency x WHERE x.dag_id = d.dag_id), '[]'::jsonb) AS dependencies,
  COALESCE((SELECT jsonb_agg(jsonb_build_object(
                      'upstream_group', x.upstream_group, 'upstream_task', x.upstream_task,
                      'downstream_group', x.downstream_group, 'downstream_task', x.downstream_task)
                      ORDER BY x.upstream_group, x.upstream_task, x.downstream_group, x.downstream_task)
            FROM v_active_group_dependency x WHERE x.dag_id = d.dag_id), '[]'::jsonb) AS group_dependencies,
  COALESCE((SELECT jsonb_agg(jsonb_build_object(
                      'check_id', c.check_id, 'scope', c.scope, 'task_id', c.task_id, 'group_id', c.group_id,
                      'check_type', c.check_type, 'params', c.params, 'target', c.target,
                      'on_fail', c.on_fail, 'blocking', c.blocking) ORDER BY c.check_id)
            FROM v_active_check c WHERE c.dag_id = d.dag_id), '[]'::jsonb) AS quality_checks
FROM dag_config d
WHERE d.is_active;
