"""The SQL in examples/ goes through the real path: Postgres -> sync loader + validation -> cache -> generator."""
import importlib.util
import pathlib

import pytest

pgserver = pytest.importorskip("pgserver")
psycopg2 = pytest.importorskip("psycopg2")
pytest.importorskip("airflow.sdk")
fakeredis = pytest.importorskip("fakeredis")
import redis  # noqa: E402
from airflow.sdk import DAG  # noqa: E402
from psycopg2.extras import RealDictCursor  # noqa: E402

from dag_factory import metadata_sync  # noqa: E402
from dag_factory.validation import validate  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parents[1]
GENERATOR = ROOT / "dags" / "dynamic_dag_generator.py"

# operators / steps each connector example must produce (task ids inside the DAG)
EXPECTED = {
    "ex_postgres_to_postgres": {"copy_orders.extract": "PostgresToGCSOperator", "copy_orders.load": "PythonOperator"},
    "ex_postgres_to_bigquery": {"load_orders.extract": "PostgresToGCSOperator", "load_orders.load": "GCSToBigQueryOperator"},
    "ex_postgres_to_gcs": {"export_orders": "PostgresToGCSOperator"},
    "ex_postgres_to_s3": {"export_orders": "SqlToS3Operator"},
    "ex_bigquery_to_postgres": {"publish_mart.extract": "BigQueryToGCSOperator", "publish_mart.load": "PythonOperator"},
    "ex_bigquery_to_bigquery": {"build_mart": "BigQueryInsertJobOperator"},
    "ex_bigquery_to_gcs": {"export_mart": "BigQueryToGCSOperator"},
    "ex_bigquery_to_s3": {"export_mart.extract": "BigQueryToGCSOperator", "export_mart.copy": "PythonOperator"},
    "ex_gcs_to_postgres": {"load_orders": "PythonOperator"},
    "ex_gcs_to_bigquery": {"load_orders": "GCSToBigQueryOperator"},
    "ex_gcs_to_gcs": {"archive_orders": "PythonOperator"},
    "ex_gcs_to_s3": {"replicate_orders": "PythonOperator"},
    "ex_s3_to_postgres": {"load_orders": "PythonOperator"},
    "ex_s3_to_bigquery": {"load_orders.copy": "PythonOperator", "load_orders.load": "GCSToBigQueryOperator"},
    "ex_s3_to_gcs": {"replicate_orders": "PythonOperator"},
    "ex_s3_to_s3": {"archive_orders": "PythonOperator"},
}


@pytest.fixture(scope="module")
def payloads(tmp_path_factory):
    server = pgserver.get_server(tmp_path_factory.mktemp("pg"))
    con = psycopg2.connect(server.get_uri())
    con.autocommit = True
    cur = con.cursor(cursor_factory=RealDictCursor)
    for f in ("sql/001_schema.sql", "sql/003_views.sql", "examples/connectors.sql", "examples/dependencies.sql"):
        cur.execute((ROOT / f).read_text())
    payloads = metadata_sync.load_payloads(cur)
    cur.execute("SELECT (SELECT count(*) FROM task_dependency WHERE dag_id = 'ex_dependencies') AS tasks, "
                "(SELECT count(*) FROM group_dependency WHERE dag_id = 'ex_dependencies') AS groups")
    payloads["_edges"] = cur.fetchone()
    yield payloads
    server.cleanup()


@pytest.fixture(scope="module")
def dags(payloads, monkeypatch_module):
    server = fakeredis.FakeServer()
    client = fakeredis.FakeRedis(server=server)
    valid = {k: v for k, v in payloads.items() if k != "_edges"}
    metadata_sync.publish(client, valid, set(valid), 1)
    monkeypatch_module.setenv("CONFIG_CACHE_URL", "redis://fake/0")
    monkeypatch_module.setattr(redis.Redis, "from_url", staticmethod(lambda url, **kw: fakeredis.FakeRedis(server=server)))
    spec = importlib.util.spec_from_file_location("examples_generator", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return {k: v for k, v in vars(module).items() if isinstance(v, DAG)}


@pytest.fixture(scope="module")
def monkeypatch_module():
    with pytest.MonkeyPatch.context() as mp:
        yield mp


def test_every_example_dag_validates(payloads):
    assert {k for k in payloads if k != "_edges"} == set(EXPECTED) | {"ex_dependencies"}
    for dag_id, payload in payloads.items():
        if dag_id != "_edges":
            validate(payload)


@pytest.mark.parametrize("dag_id", sorted(EXPECTED))
def test_every_connector_example_builds_the_expected_steps(dags, dag_id):
    dag = dags[dag_id]
    built = {tid: type(task).__name__ for tid, task in dag.task_dict.items()}
    assert built == EXPECTED[dag_id]


def test_dependency_example(payloads, dags):
    assert dict(payloads["_edges"]) == {"tasks": 2, "groups": 1}     # 2 task edges + ONE group edge (3 x 2 tasks)
    dag = dags["ex_dependencies"]
    ingests = {"ingest.ingest_orders", "ingest.ingest_customers", "ingest.ingest_products"}
    marts = {"mart.mart_sales", "mart.mart_inventory"}
    for mart in marts:                                                # multiple upstream
        assert dag.task_dict[mart].upstream_task_ids == ingests
    for ingest in ingests:                                            # multiple downstream
        assert dag.task_dict[ingest].downstream_task_ids == marts
    assert dag.task_dict["report"].upstream_task_ids == marts


def test_postgres_extract_streams_rows_instead_of_loading_them_all(dags):
    op = dags["ex_postgres_to_gcs"].task_dict["export_orders"]
    assert op.use_server_side_cursor is True and op.cursor_itersize == 20_000
