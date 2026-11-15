-- Config DB (separate from the Airflow metastore). PostgreSQL 14+
CREATE TABLE task_type_catalog (          -- 'transfer' (any source -> any sink) + the four legacy aliases
  task_type    TEXT PRIMARY KEY,
  source_type  TEXT NOT NULL,
  sink_type    TEXT NOT NULL,
  config_schema JSONB NOT NULL DEFAULT '{}'
);
INSERT INTO task_type_catalog(task_type, source_type, sink_type) VALUES
 ('transfer','*','*'),
 ('gcs_to_bq','gcs','bigquery'),('bq_to_bq','bigquery','bigquery'),
 ('pg_to_bq','postgres','bigquery'),('bq_to_files','bigquery','gcs');

CREATE TABLE connector_catalog (          -- drives the UI source / sink pickers; mirrors dags/dag_factory/connectors/
  system       TEXT NOT NULL,             -- postgres | bigquery | gcs | s3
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

CREATE TABLE dag_config (                 -- UI: project_name/team_name -> dag
  dag_id        TEXT PRIMARY KEY CHECK (dag_id ~ '^[A-Za-z0-9_.-]{1,250}$'),
  team_name     TEXT NOT NULL,
  project_name  TEXT NOT NULL,
  description   TEXT,
  schedule      TEXT,                     -- cron / preset / NULL
  start_date    DATE NOT NULL DEFAULT CURRENT_DATE,
  max_active_runs INT NOT NULL DEFAULT 1,
  default_args  JSONB NOT NULL DEFAULT '{}',
  tags          TEXT[] NOT NULL DEFAULT '{}',
  owner_email   TEXT,
  is_active     BOOLEAN NOT NULL DEFAULT TRUE,
  content_hash  TEXT,                     -- written by sync job
  config_updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (team_name, project_name)
);

CREATE TABLE task_group_config (
  dag_id       TEXT NOT NULL REFERENCES dag_config ON DELETE CASCADE,
  group_id     TEXT NOT NULL,
  parent_group TEXT,
  PRIMARY KEY (dag_id, group_id),
  FOREIGN KEY (dag_id, parent_group) REFERENCES task_group_config (dag_id, group_id)
);

CREATE TABLE task_config (                -- UI: etl_name -> task
  dag_id        TEXT NOT NULL REFERENCES dag_config ON DELETE CASCADE,
  task_id       TEXT NOT NULL,            -- etl_name
  group_id      TEXT,
  task_type     TEXT NOT NULL DEFAULT 'transfer' REFERENCES task_type_catalog,
  source_type   TEXT,                     -- postgres | bigquery | gcs | s3   (task_type 'transfer')
  sink_type     TEXT,                     -- postgres | bigquery | gcs | s3   (any combination)
  source_config JSONB NOT NULL DEFAULT '{}',
  sink_config   JSONB NOT NULL DEFAULT '{}',
  staging_config JSONB NOT NULL DEFAULT '{}', -- {"uri":"gs://bucket/path","format":"parquet"}: needed when data must pass through files
  mapping       JSONB,                    -- list of overrides -> dynamic task mapping
  params        JSONB NOT NULL DEFAULT '{}', -- retries, pool, retry_delay_seconds
  is_active     BOOLEAN NOT NULL DEFAULT TRUE,
  PRIMARY KEY (dag_id, task_id),
  FOREIGN KEY (dag_id, group_id) REFERENCES task_group_config (dag_id, group_id),
  CONSTRAINT task_config_route_chk CHECK ((task_type = 'transfer') = (source_type IS NOT NULL AND sink_type IS NOT NULL))
);

CREATE TABLE task_dependency (            -- UI: upstream/downstream
  dag_id     TEXT NOT NULL,
  upstream   TEXT NOT NULL,
  downstream TEXT NOT NULL,
  PRIMARY KEY (dag_id, upstream, downstream),
  CHECK (upstream <> downstream),
  FOREIGN KEY (dag_id, upstream)   REFERENCES task_config ON DELETE CASCADE,
  FOREIGN KEY (dag_id, downstream) REFERENCES task_config ON DELETE CASCADE
);

CREATE TABLE quality_check_config (       -- quality monitoring: checks run by gate tasks (see dags/dag_factory/quality/)
  dag_id     TEXT NOT NULL REFERENCES dag_config ON DELETE CASCADE,
  check_id   TEXT NOT NULL CHECK (check_id ~ '^[A-Za-z0-9_.-]{1,250}$'),
  scope      TEXT NOT NULL CHECK (scope IN ('task','group','dag')),
  task_id    TEXT,                        -- scope 'task': check the sink of this task
  group_id   TEXT,                        -- scope 'group': gate at the end of this group
  check_type TEXT NOT NULL,               -- row_count | not_null | unique | freshness | custom_sql | files
  params     JSONB NOT NULL DEFAULT '{}',
  target     JSONB,                       -- {"type":"bigquery","table":..} | {"type":"s3","uri":..}; required for group / dag scope
  on_fail    TEXT NOT NULL DEFAULT 'fail' CHECK (on_fail IN ('fail','warn')),
  blocking   BOOLEAN NOT NULL DEFAULT FALSE, -- task scope only: run right after the task so downstream tasks wait
  is_active  BOOLEAN NOT NULL DEFAULT TRUE,
  PRIMARY KEY (dag_id, check_id),
  FOREIGN KEY (dag_id, task_id)  REFERENCES task_config (dag_id, task_id) ON DELETE CASCADE,
  FOREIGN KEY (dag_id, group_id) REFERENCES task_group_config (dag_id, group_id) ON DELETE CASCADE,
  CHECK ((scope = 'task'  AND task_id IS NOT NULL AND group_id IS NULL)
      OR (scope = 'group' AND group_id IS NOT NULL AND task_id IS NULL)
      OR (scope = 'dag'   AND task_id IS NULL AND group_id IS NULL)),
  CHECK (scope = 'task' OR NOT blocking)
);

CREATE TABLE dag_config_history (         -- audit + rollback
  id BIGSERIAL PRIMARY KEY, dag_id TEXT NOT NULL, content_hash TEXT NOT NULL,
  payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE sync_log (
  id BIGSERIAL PRIMARY KEY, run_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  dag_id TEXT, status TEXT NOT NULL, message TEXT   -- written | failed | removed
);

-- any child change marks the parent DAG dirty
CREATE FUNCTION touch_dag() RETURNS trigger AS $$
BEGIN
  UPDATE dag_config SET config_updated_at = now()
   WHERE dag_id = COALESCE(NEW.dag_id, OLD.dag_id);
  RETURN NULL;
END $$ LANGUAGE plpgsql;
CREATE TRIGGER t_grp  AFTER INSERT OR UPDATE OR DELETE ON task_group_config FOR EACH ROW EXECUTE FUNCTION touch_dag();
CREATE TRIGGER t_task AFTER INSERT OR UPDATE OR DELETE ON task_config       FOR EACH ROW EXECUTE FUNCTION touch_dag();
CREATE TRIGGER t_dep  AFTER INSERT OR UPDATE OR DELETE ON task_dependency   FOR EACH ROW EXECUTE FUNCTION touch_dag();
CREATE TRIGGER t_qc   AFTER INSERT OR UPDATE OR DELETE ON quality_check_config FOR EACH ROW EXECUTE FUNCTION touch_dag();
CREATE INDEX ON task_config (dag_id);
CREATE INDEX ON task_dependency (dag_id);
CREATE INDEX ON quality_check_config (dag_id);
CREATE INDEX ON dag_config (team_name);
