"""Builds the sample DAG with real Airflow 3 and the Google provider. Skipped when they are not installed."""
import importlib.util
import json
import pathlib

import pytest
from sample_payload import PAYLOAD, fresh

pytest.importorskip("airflow.sdk")
pytest.importorskip("airflow.providers.google")
fakeredis = pytest.importorskip("fakeredis")
import redis  # noqa: E402

from airflow.sdk import DAG  # noqa: E402
from dag_factory import metadata_sync  # noqa: E402

GENERATOR = pathlib.Path(__file__).resolve().parents[1] / "dags" / "dynamic_dag_generator.py"


@pytest.fixture
def dags(monkeypatch):
    server = fakeredis.FakeServer()
    monkeypatch.setenv("CONFIG_CACHE_URL", "redis://fake/0")
    monkeypatch.setattr(redis.Redis, "from_url", staticmethod(lambda url, **kw: fakeredis.FakeRedis(server=server)))
    client = fakeredis.FakeRedis(server=server)
    metadata_sync.publish(client, {"sales_daily": fresh()}, {"sales_daily"}, 1)        # the real sync code path
    broken = fresh()
    broken.update(dag_id="broken_dag", dependencies=[*PAYLOAD["dependencies"],
                  {"upstream": "export_csv", "downstream": "orders_gcs"}])             # cycle, bypassing the sync
    client.hset("metadata:dags:0", "broken_dag", json.dumps(broken))
    spec = importlib.util.spec_from_file_location("dynamic_dag_generator", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return {k: v for k, v in vars(module).items() if isinstance(v, DAG)}


def test_broken_dag_is_skipped_and_others_load(dags):
    assert set(dags) == {"sales_daily"}


def test_groups_nested_and_tasks_prefixed(dags):
    dag = dags["sales_daily"]
    assert dag.task_group_dict["ingest.ingest_pg"].parent_group.group_id == "ingest"
    assert {"mart.daily_mart", "ingest.orders_gcs", "export_csv"} <= set(dag.task_dict)


def test_multi_step_type_becomes_extract_then_load(dags):
    dag = dags["sales_daily"]
    load = dag.task_dict["ingest.ingest_pg.customers_pg.load"]
    assert load.upstream_task_ids == {"ingest.ingest_pg.customers_pg.extract"}


def test_dependencies_follow_upstream_downstream(dags):
    dag = dags["sales_daily"]
    assert dag.task_dict["mart.daily_mart"].upstream_task_ids == {      # orders_gcs is guarded by a blocking check
        "ingest.orders_gcs_quality", "ingest.multi_tables", "ingest.ingest_pg.customers_pg.load",
        "ingest.ingest_pg.quality_check"}                                # + the group dependency ingest >> mart
    assert dag.task_dict["export_csv"].upstream_task_ids == {"mart.daily_mart", "mart.quality_check"}


def test_mapping_and_params(dags):
    dag = dags["sales_daily"]
    assert type(dag.task_dict["ingest.multi_tables"]).__name__ == "MappedOperator"
    assert dag.task_dict["ingest.orders_gcs"].retries == 2


# ---- free composition ----
def test_any_source_any_sink_tasks_are_built(dags):
    dag = dags["sales_daily"]
    assert type(dag.task_dict["lake.orders_to_s3"]).__name__ == "SqlToS3Operator"
    stage = dag.task_dict["lake.mart_to_s3.extract"]                       # bigquery -> s3: export to GCS, then copy
    assert type(stage).__name__ == "BigQueryToGCSOperator"
    copy = dag.task_dict["lake.mart_to_s3.copy"]
    assert copy.upstream_task_ids == {"lake.mart_to_s3.extract"}
    assert copy.python_callable.__name__ == "copy_objects"
    load = dag.task_dict["lake.s3_to_pg"]                                  # s3 -> postgres: one runtime step
    assert load.python_callable.__name__ == "load_files_to_postgres" and load.op_kwargs["write_mode"] == "truncate"


def test_free_route_depends_like_any_other_task(dags):
    dag = dags["sales_daily"]
    assert dag.task_dict["lake.s3_to_pg"].upstream_task_ids == {"lake.orders_to_s3"}
    assert "lake.mart_to_s3.extract" in dag.task_dict["mart.daily_mart"].downstream_task_ids


# ---- quality gates ----
def test_blocking_check_sits_between_task_and_downstream(dags):
    dag = dags["sales_daily"]
    check = dag.task_dict["ingest.orders_gcs_quality"]
    assert check.upstream_task_ids == {"ingest.orders_gcs"}
    assert "mart.daily_mart" in check.downstream_task_ids


def test_group_gate_is_the_last_task_of_its_group(dags):
    dag = dags["sales_daily"]
    gate = dag.task_dict["ingest.ingest_pg.quality_check"]
    assert gate.upstream_task_ids == {"ingest.ingest_pg.customers_pg.load"}
    assert gate.downstream_task_ids == {"dag_quality_gate",                # leaf of the group => the DAG gate waits,
                                        "mart.daily_mart"}                  # and so does group dependency ingest >> mart
    mart = dag.task_dict["mart.quality_check"]
    assert mart.upstream_task_ids == {"mart.daily_mart"}


def test_dag_gate_waits_for_everything(dags):
    dag = dags["sales_daily"]
    gate = dag.task_dict["dag_quality_gate"]
    assert dag.leaves == [gate]                                           # nothing runs after it: DAG success follows it
    assert {"export_csv", "mart.quality_check", "ingest.ingest_pg.quality_check", "lake.quality_check"} <= gate.upstream_task_ids
    assert gate.op_kwargs["checks"][0]["check_id"] == "export_present"


def test_non_blocking_task_checks_run_in_the_group_gate(dags):
    dag = dags["sales_daily"]
    ids = [c["check_id"] for c in dag.task_dict["ingest.ingest_pg.quality_check"].op_kwargs["checks"]]
    assert ids == ["customers_unique"]
    assert "ingest.quality_check" not in dag.task_dict                    # no checks assigned => no gate


def test_a_dag_without_checks_has_no_gates(monkeypatch):
    server = fakeredis.FakeServer()
    cfg = fresh()
    cfg["quality_checks"] = []
    monkeypatch.setenv("CONFIG_CACHE_URL", "redis://fake/0")
    monkeypatch.setattr(redis.Redis, "from_url", staticmethod(lambda url, **kw: fakeredis.FakeRedis(server=server)))
    metadata_sync.publish(fakeredis.FakeRedis(server=server), {"sales_daily": cfg}, {"sales_daily"}, 1)
    spec = importlib.util.spec_from_file_location("gen2", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    dag = module.sales_daily
    assert not [t for t in dag.task_dict if "quality" in t]


def test_gate_fails_the_task_on_a_blocking_failure_and_passes_warnings(monkeypatch):
    from airflow.exceptions import AirflowFailException

    from dag_factory.quality import gate

    class Rows:
        def first(self, sql):
            return (0,)
    check = lambda cid, on_fail: {"check_id": cid, "check_type": "row_count", "scope": "dag", "params": {},
                                  "target": {"type": "postgres", "table": "t", "conn_id": "c"}, "on_fail": on_fail}
    import dag_factory.quality.runners as runners
    monkeypatch.setattr(runners, "get_runner", lambda target: Rows())
    with pytest.raises(AirflowFailException, match="FAIL"):
        gate.run_quality_gate(label="x", checks=[check("a", "fail")])
    assert gate.run_quality_gate(label="x", checks=[check("b", "warn")])[0]["status"] == "failed"


# ---- group-level dependencies ----
def test_group_to_group_waits_for_the_last_tasks_including_the_gate(dags):
    mart_start = dags["sales_daily"].task_dict["mart.daily_mart"]
    # nested group ingest_pg and its gate count as part of ingest; tasks inside ingest that have downstream
    # tasks in the group are not leaves, so only the last ones are linked
    assert {"ingest.orders_gcs_quality", "ingest.multi_tables", "ingest.ingest_pg.quality_check"} \
        <= mart_start.upstream_task_ids
    assert "ingest.orders_gcs" not in mart_start.upstream_task_ids


def test_group_to_task_and_task_to_group(dags):
    dag = dags["sales_daily"]
    assert "mart.quality_check" in dag.task_dict["export_csv"].upstream_task_ids          # group -> task
    for first in ("lake.orders_to_s3", "lake.mart_to_s3.extract"):                         # task -> group
        assert "export_csv" in dag.task_dict[first].upstream_task_ids
    assert "export_csv" not in dag.task_dict["lake.s3_to_pg"].upstream_task_ids            # only the first tasks


def test_dag_without_group_dependencies_key_still_builds(monkeypatch):
    server = fakeredis.FakeServer()
    cfg = fresh()
    cfg.pop("group_dependencies")                                                          # payload cached before this feature
    monkeypatch.setenv("CONFIG_CACHE_URL", "redis://fake/0")
    monkeypatch.setattr(redis.Redis, "from_url", staticmethod(lambda url, **kw: fakeredis.FakeRedis(server=server)))
    metadata_sync.publish(fakeredis.FakeRedis(server=server), {"sales_daily": cfg}, {"sales_daily"}, 1)
    spec = importlib.util.spec_from_file_location("gen3", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.sales_daily.task_dict["export_csv"].upstream_task_ids == {"mart.daily_mart"}


def test_big_table_can_be_split_with_mapping_on_a_postgres_to_s3_task(monkeypatch):
    """The recipe in docs/OPERATIONS.md (5c): one task, one instance per date range, each with its own folder."""
    server = fakeredis.FakeServer()
    cfg = fresh()
    task = next(t for t in cfg["tasks"] if t["task_id"] == "orders_to_s3")
    task["mapping"] = [
        {"source": {"sql": "select * from orders where created_at >= '2026-01-01' and created_at < '2026-02-01'"},
         "sink": {"uri": "s3://lake/orders/2026-01/"}},
        {"source": {"sql": "select * from orders where created_at >= '2026-02-01' and created_at < '2026-03-01'"},
         "sink": {"uri": "s3://lake/orders/2026-02/"}}]
    cfg["quality_checks"] = [c for c in cfg["quality_checks"] if c["task_id"] != "orders_to_s3"]   # keep the test focused
    monkeypatch.setenv("CONFIG_CACHE_URL", "redis://fake/0")
    monkeypatch.setattr(redis.Redis, "from_url", staticmethod(lambda url, **kw: fakeredis.FakeRedis(server=server)))
    metadata_sync.publish(fakeredis.FakeRedis(server=server), {"sales_daily": cfg}, {"sales_daily"}, 1)
    spec = importlib.util.spec_from_file_location("gen4", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    mapped = module.sales_daily.task_dict["lake.orders_to_s3"]
    assert type(mapped).__name__ == "MappedOperator"
    entries = mapped.expand_input.value
    assert [e["s3_key"] for e in entries] == ["orders/2026-01/part-0.parquet", "orders/2026-02/part-0.parquet"]
    assert all("created_at >=" in e["query"] for e in entries)
