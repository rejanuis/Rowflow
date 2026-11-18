"""What the config database itself enforces for group_dependency (real Postgres)."""
import pathlib

import pytest

pgserver = pytest.importorskip("pgserver")
psycopg2 = pytest.importorskip("psycopg2")
from psycopg2.extras import RealDictCursor  # noqa: E402

from dag_factory.metadata_sync import load_payloads  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parents[1]


@pytest.fixture
def cur(tmp_path):
    server = pgserver.get_server(tmp_path)
    con = psycopg2.connect(server.get_uri())
    con.autocommit = True
    cur = con.cursor(cursor_factory=RealDictCursor)
    for f in ("sql/001_schema.sql", "sql/003_views.sql"):
        cur.execute((ROOT / f).read_text())
    cur.execute("INSERT INTO dag_config(dag_id, team_name, project_name) VALUES ('d', 't', 'p')")
    cur.execute("INSERT INTO task_group_config VALUES ('d','a',NULL), ('d','b',NULL)")
    cur.execute("""INSERT INTO task_config(dag_id, task_id, group_id, source_type, sink_type, source_config, sink_config)
        VALUES ('d','t1','a','gcs','bigquery','{"uri":"gs://b/x/*.csv"}','{"table":"p.d.t"}'),
               ('d','t2','b','gcs','bigquery','{"uri":"gs://b/x/*.csv"}','{"table":"p.d.t"}')""")
    yield cur
    server.cleanup()


def rejected(cur, sql):
    try:
        cur.execute(sql)
    except psycopg2.Error:
        return True
    return False


@pytest.mark.parametrize("sql", [
    "INSERT INTO group_dependency(dag_id) VALUES ('d')",                                                      # no ends
    "INSERT INTO group_dependency(dag_id, upstream_group, upstream_task, downstream_group) VALUES ('d','a','t1','b')",
    "INSERT INTO group_dependency(dag_id, upstream_group) VALUES ('d','a')",                                  # no downstream
    "INSERT INTO group_dependency(dag_id, upstream_task, downstream_task) VALUES ('d','t1','t2')",            # task -> task
    "INSERT INTO group_dependency(dag_id, upstream_group, downstream_group) VALUES ('d','a','a')",            # itself
    "INSERT INTO group_dependency(dag_id, upstream_group, downstream_group) VALUES ('d','a','ghost')",        # unknown group
    "INSERT INTO group_dependency(dag_id, upstream_group, downstream_task) VALUES ('d','a','ghost')"])        # unknown task
def test_invalid_rows_are_rejected(cur, sql):
    assert rejected(cur, sql)


def test_duplicates_are_rejected_for_every_form(cur):
    for cols, vals in [("upstream_group, downstream_group", "'a','b'"), ("upstream_group, downstream_task", "'a','t2'"),
                       ("upstream_task, downstream_group", "'t1','b'")]:
        cur.execute(f"INSERT INTO group_dependency(dag_id, {cols}) VALUES ('d', {vals})")
        assert rejected(cur, f"INSERT INTO group_dependency(dag_id, {cols}) VALUES ('d', {vals})")


def test_payload_contains_active_group_dependencies_and_follows_soft_delete(cur):
    cur.execute("INSERT INTO group_dependency(dag_id, upstream_group, downstream_group) VALUES ('d','a','b')")
    cur.execute("INSERT INTO group_dependency(dag_id, upstream_group, downstream_task) VALUES ('d','a','t2')")
    assert load_payloads(cur)["d"]["group_dependencies"] == [
        {"upstream_group": "a", "upstream_task": None, "downstream_group": "b", "downstream_task": None},
        {"upstream_group": "a", "upstream_task": None, "downstream_group": None, "downstream_task": "t2"}]
    cur.execute("UPDATE task_config SET is_active = false WHERE task_id = 't2'")           # soft delete drops its edge
    assert len(load_payloads(cur)["d"]["group_dependencies"]) == 1


def test_changes_mark_the_dag_dirty_and_deletes_cascade(cur):
    cur.execute("SELECT config_updated_at AS t FROM dag_config WHERE dag_id = 'd'")
    before = cur.fetchone()["t"]
    cur.execute("INSERT INTO group_dependency(dag_id, upstream_group, downstream_group) VALUES ('d','a','b')")
    cur.execute("SELECT config_updated_at AS t FROM dag_config WHERE dag_id = 'd'")
    assert cur.fetchone()["t"] > before                                                    # sync will republish
    cur.execute("DELETE FROM task_config WHERE task_id = 't2'")                            # a group can only be removed
    cur.execute("DELETE FROM task_group_config WHERE group_id = 'b'")                      # once it has no tasks
    cur.execute("SELECT count(*) AS n FROM group_dependency")
    assert cur.fetchone()["n"] == 0                                                        # edges go with their group


# ---- the views file refuses to run against tables from an older version ----
def views_error(cur):
    try:
        cur.execute((ROOT / "sql/003_views.sql").read_text())
    except psycopg2.Error as e:
        return str(e)
    return None


def test_views_file_runs_on_current_tables(cur):
    assert views_error(cur) is None


@pytest.mark.parametrize("breakage, advice", [
    ("DROP TABLE group_dependency CASCADE", "migrations/006"),
    ("ALTER TABLE task_config ADD COLUMN task_type text", "005_drop_task_type"),
    ("ALTER TABLE task_config DROP COLUMN source_type CASCADE", "from an older version"),
    ("DROP TABLE quality_check_config CASCADE", "from an older version")])
def test_views_file_explains_what_to_run_when_tables_are_older(cur, breakage, advice):
    cur.execute(breakage)
    message = views_error(cur)
    assert message and advice in message and "does not exist" not in message.split("\n")[0]
