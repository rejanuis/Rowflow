-- Group-level dependencies: "every task of group A before group B", or group -> task / task -> group.
-- Existing tables and rows are untouched. Run this file, then re-run sql/003_views.sql, then trigger
-- metadata_sync. Fresh installs do not need this file: sql/001_schema.sql already contains it.
BEGIN;

CREATE TABLE group_dependency (          -- UI: group-level upstream/downstream (an edge with at least one group end)
  id               BIGSERIAL PRIMARY KEY,
  dag_id           TEXT NOT NULL,
  upstream_group   TEXT,                  -- exactly one of upstream_group / upstream_task
  upstream_task    TEXT,
  downstream_group TEXT,                  -- exactly one of downstream_group / downstream_task
  downstream_task  TEXT,
  FOREIGN KEY (dag_id, upstream_group)   REFERENCES task_group_config (dag_id, group_id) ON DELETE CASCADE,
  FOREIGN KEY (dag_id, downstream_group) REFERENCES task_group_config (dag_id, group_id) ON DELETE CASCADE,
  FOREIGN KEY (dag_id, upstream_task)    REFERENCES task_config (dag_id, task_id)        ON DELETE CASCADE,
  FOREIGN KEY (dag_id, downstream_task)  REFERENCES task_config (dag_id, task_id)        ON DELETE CASCADE,
  CHECK ((upstream_group IS NULL) <> (upstream_task IS NULL)),
  CHECK ((downstream_group IS NULL) <> (downstream_task IS NULL)),
  CHECK (upstream_group IS NOT NULL OR downstream_group IS NOT NULL),   -- task -> task belongs in task_dependency
  CHECK (upstream_group IS DISTINCT FROM downstream_group)
);
CREATE UNIQUE INDEX ON group_dependency (dag_id, COALESCE(upstream_group, ''), COALESCE(upstream_task, ''),
                                         COALESCE(downstream_group, ''), COALESCE(downstream_task, ''));
CREATE INDEX ON group_dependency (dag_id);

CREATE TRIGGER t_gdep AFTER INSERT OR UPDATE OR DELETE ON group_dependency FOR EACH ROW EXECUTE FUNCTION touch_dag();

COMMIT;
