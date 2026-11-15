import pytest
from sample_payload import _check, fresh

from dag_factory.connectors import SINKS, SOURCES
from dag_factory.validation import ConfigError, validate


def task(cfg, task_id):
    return next(t for t in cfg["tasks"] if t["task_id"] == task_id)


def check(cfg, check_id):
    return next(c for c in cfg["quality_checks"] if c["check_id"] == check_id)


def test_sample_payload_is_valid():
    validate(fresh())


def test_payload_without_quality_checks_or_staging_keys_is_still_valid():
    cfg = fresh()                                              # payloads cached before this feature have neither
    cfg.pop("quality_checks")
    for t in cfg["tasks"]:
        t.pop("staging_config"), t.pop("source_type"), t.pop("sink_type")
    cfg["tasks"] = [t for t in cfg["tasks"] if t["task_type"] != "transfer"]
    cfg["dependencies"] = [d for d in cfg["dependencies"] if d["downstream"] not in ("mart_to_s3", "s3_to_pg")]
    validate(cfg)


def test_all_connectors_are_discovered():
    assert tuple(SOURCES) == ("bigquery", "gcs", "postgres", "s3")
    assert tuple(SINKS) == ("bigquery", "gcs", "postgres", "s3")


# ---- tasks and routes ----
def break_table(c): task(c, "daily_mart")["sink_config"]["table"] = "oops"
def break_write(c): task(c, "daily_mart")["sink_config"]["write_disposition"] = "APPEND"
def break_type(c): task(c, "daily_mart")["task_type"] = "nope"
def break_traversal(c): task(c, "daily_mart")["task_type"] = "../../os"
def break_objects(c): task(c, "orders_gcs")["source_config"]["objects"] = "a.csv"
def break_uri(c): task(c, "export_csv")["sink_config"]["uri"] = "s3://x"
def break_mapping_pg(c): task(c, "customers_pg")["mapping"] = [{}]
def break_mapping_entry(c): task(c, "multi_tables")["mapping"][1]["sink"] = {}
def break_params(c): task(c, "orders_gcs")["params"] = {"queue": "x"}
def break_cycle(c): c["dependencies"].append({"upstream": "export_csv", "downstream": "orders_gcs"})
def break_ref(c): c["dependencies"].append({"upstream": "orders_gcs", "downstream": "ghost"})
def break_self(c): c["dependencies"].append({"upstream": "orders_gcs", "downstream": "orders_gcs"})
def break_group_cycle(c): c["groups"][0]["parent_group"] = "ingest_pg"
def break_group_ref(c): task(c, "daily_mart")["group_id"] = "ghost"
def break_empty(c): c["tasks"], c["dependencies"], c["quality_checks"] = [], [], []
def break_source_type(c): task(c, "orders_to_s3")["source_type"] = "oracle"
def break_sink_type(c): task(c, "orders_to_s3")["sink_type"] = "../os"
def break_half_pair(c): task(c, "orders_to_s3")["sink_type"] = None
def break_no_staging(c): task(c, "mart_to_s3")["staging_config"] = {}
def break_staging_medium(c): task(c, "mart_to_s3")["staging_config"] = {"uri": "s3://stg/x"}
def break_staging_uri(c): task(c, "mart_to_s3")["staging_config"] = {"uri": "stg/x"}
def break_avro(c): task(c, "orders_to_s3")["sink_config"]["format"] = "avro"
def break_s3_uri(c): task(c, "orders_to_s3")["sink_config"]["uri"] = "gs://lake/x"
def break_pg_table(c): task(c, "s3_to_pg")["sink_config"]["table"] = "a.b.c"
def break_pg_mode(c): task(c, "s3_to_pg")["sink_config"]["write_mode"] = "merge"
def break_pg_conn(c): task(c, "s3_to_pg")["sink_config"].pop("conn_id")
def break_sql_and_table(c): task(c, "orders_to_s3")["source_config"]["table"] = "public.orders"
def break_temp_table(c): task(c, "mart_to_s3")["source_config"] = {"sql": "select 1"}
def break_format(c): task(c, "orders_to_s3")["sink_config"]["format"] = "xml"


@pytest.mark.parametrize("breaker, message", [
    (break_table, "project.dataset.table"), (break_write, "write_disposition"), (break_type, "unknown task_type"),
    (break_traversal, "unknown task_type"), (break_objects, "list of strings"), (break_uri, "gs://"),
    (break_mapping_pg, "mapping not supported"), (break_mapping_entry, "missing sink.table"),
    (break_params, "disallowed params"), (break_cycle, "dependency cycle"), (break_ref, "unknown/inactive"),
    (break_self, "self dependency"), (break_group_cycle, "cycle in task group"),
    (break_group_ref, "unknown group"), (break_empty, "no active tasks"),
    (break_source_type, "unknown source_type 'oracle'"), (break_sink_type, "unknown sink_type"),
    (break_half_pair, "must be set together"), (break_no_staging, "staging.uri is required"),
    (break_staging_medium, "staging.uri must be on gcs"), (break_staging_uri, "gs:// or s3://"),
    (break_avro, "cannot write avro"), (break_s3_uri, "s3://"), (break_pg_table, "[schema.]table"),
    (break_pg_mode, "write_mode"), (break_pg_conn, "missing sink.conn_id"),
    (break_sql_and_table, "either source.sql or source.table"), (break_temp_table, "temp_table"),
    (break_format, "format must be one of")])
def test_invalid_configs_are_rejected(breaker, message):
    cfg = fresh()
    breaker(cfg)
    with pytest.raises(ConfigError, match=message.replace("[", r"\[").replace("]", r"\]")):
        validate(cfg)


def test_mapping_is_fine_for_single_step_free_routes():
    cfg = fresh()
    t = task(cfg, "s3_to_pg")
    t["mapping"] = [{"source": {"uri": "s3://lake/a/*.csv"}, "sink": {"table": "public.a"}},
                    {"source": {"uri": "s3://lake/b/*.csv"}, "sink": {"table": "public.b"}}]
    validate(cfg)


def test_mapping_is_rejected_for_multi_step_free_routes():
    cfg = fresh()
    task(cfg, "mart_to_s3")["mapping"] = [{}]
    with pytest.raises(ConfigError, match="mapping not supported for bigquery -> s3"):
        validate(cfg)


# ---- quality checks ----
def break_check_type(c): check(c, "orders_not_empty")["check_type"] = "vibes"
def break_check_scope(c): check(c, "orders_not_empty")["scope"] = "table"
def break_check_task(c): check(c, "orders_not_empty")["task_id"] = "ghost"
def break_check_group(c): check(c, "mart_fresh")["group_id"] = "ghost"
def break_group_no_target(c): check(c, "mart_fresh")["target"] = None
def break_dag_no_target(c): check(c, "export_present")["target"] = None
def break_blocking_group(c): check(c, "mart_fresh")["blocking"] = True
def break_on_fail(c): check(c, "mart_fresh")["on_fail"] = "shrug"
def break_dup_id(c): c["quality_checks"].append(dict(check(c, "orders_not_empty")))
def break_sql_on_files(c): check(c, "lake_files").update(check_type="row_count", params={})
def break_files_on_table(c): check(c, "orders_not_empty").update(check_type="files", params={})
def break_columns(c): check(c, "customers_unique")["params"] = {"columns": ["id; drop table x"]}
def break_where(c): check(c, "orders_not_empty")["params"] = {"where": "1=1; delete from t"}
def break_bounds(c): check(c, "orders_not_empty")["params"] = {"min_rows": 10, "max_rows": 1}
def break_fresh_param(c): check(c, "mart_fresh")["params"] = {"column": "order_ts"}
def break_target_table(c): check(c, "mart_fresh")["target"]["table"] = "oops"
def break_target_type(c): check(c, "mart_fresh")["target"]["type"] = "mysql"
def break_collision(c): task(c, "export_csv")["task_id"] = "orders_gcs_quality"; c["dependencies"] = [
    d for d in c["dependencies"] if "export_csv" not in (d["upstream"], d["downstream"])] \
    + [{"upstream": "daily_mart", "downstream": "orders_gcs_quality"}]
def break_gate_name(c): task(c, "export_csv")["task_id"] = "quality_check"; c["dependencies"] = [
    d for d in c["dependencies"] if "export_csv" not in (d["upstream"], d["downstream"])]


@pytest.mark.parametrize("breaker, message", [
    (break_check_type, "unknown check_type"), (break_check_scope, "scope must be one of"),
    (break_check_task, "unknown task 'ghost'"), (break_check_group, "unknown group 'ghost'"),
    (break_group_no_target, "needs a target"), (break_dag_no_target, "needs a target"),
    (break_blocking_group, "blocking is only possible"), (break_on_fail, "on_fail must be one of"),
    (break_dup_id, "duplicate check_id"), (break_sql_on_files, "needs a table target"),
    (break_files_on_table, "needs a file target"), (break_columns, "columns must be"),
    (break_where, "single SQL expression"), (break_bounds, "must not exceed"),
    (break_fresh_param, "missing max_age_hours"), (break_target_table, "project.dataset.table"),
    (break_target_type, "target.type must be one of"), (break_collision, "collides with a generated quality task"),
    (break_gate_name, "collides with a generated quality task")])
def test_invalid_quality_checks_are_rejected(breaker, message):
    cfg = fresh()
    breaker(cfg)
    with pytest.raises(ConfigError, match=message):
        validate(cfg)


def test_mapped_task_gets_one_check_per_entry():
    from dag_factory.quality import plan_checks
    cfg = fresh()
    cfg["quality_checks"].append(_check("multi_rows", "task", "row_count", task_id="multi_tables"))
    validate(cfg)
    ids = [c["check_id"] for c in plan_checks(cfg).groups["ingest"]]
    assert ids == ["multi_rows[0]", "multi_rows[1]"]
