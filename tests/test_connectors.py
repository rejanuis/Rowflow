"""Free composition: every source can be combined with every sink. Pure Python (no Airflow needed)."""
import itertools

import pytest

from dag_factory.connectors import SINKS, SOURCES, catalog
from dag_factory.connectors.base import RouteError, folder_of, infer_format, literal_prefix, normalize_format
from dag_factory.connectors.compose import plan
from dag_factory.connectors.legacy import resolve

SRC = {"postgres": {"conn_id": "pg", "sql": "select 1"}, "bigquery": {"table": "p.d.t"},
       "gcs": {"uri": "gs://raw/orders/*.csv"}, "s3": {"uri": "s3://raw/orders/*.csv"}}
SNK = {"postgres": {"conn_id": "pg2", "table": "public.orders"}, "bigquery": {"table": "p.d.out"},
       "gcs": {"uri": "gs://out/x/"}, "s3": {"uri": "s3://out/x/"}}
STAGING = {"uri": "gs://stg/staging"}

EXPECTED = {
    ("postgres", "postgres"): ["extract", "load"], ("postgres", "bigquery"): ["extract", "load"],
    ("postgres", "gcs"): ["extract"], ("postgres", "s3"): ["extract"],
    ("bigquery", "postgres"): ["extract", "load"], ("bigquery", "bigquery"): ["query"],
    ("bigquery", "gcs"): ["extract"], ("bigquery", "s3"): ["extract", "copy"],
    ("gcs", "postgres"): ["load"], ("gcs", "bigquery"): ["load"], ("gcs", "gcs"): ["copy"], ("gcs", "s3"): ["copy"],
    ("s3", "postgres"): ["load"], ("s3", "bigquery"): ["copy", "load"], ("s3", "gcs"): ["copy"], ("s3", "s3"): ["copy"],
}


def names(src, snk, staging=STAGING, source=None, sink=None):
    return [a.name for a in plan("t", src, source or SRC[src], snk, sink or SNK[snk], staging)]


def test_registry_lists_four_systems_in_both_roles():
    assert set(SOURCES) == set(SINKS) == {"postgres", "bigquery", "gcs", "s3"}
    assert len(catalog()) == 8


@pytest.mark.parametrize("src, snk", list(itertools.product(SRC, SNK)))
def test_every_source_sink_pair_has_a_route(src, snk):
    assert names(src, snk) == EXPECTED[(src, snk)]


@pytest.mark.parametrize("src, snk", [(s, k) for s, k in itertools.product(SRC, SNK) if len(EXPECTED[(s, k)]) == 1])
def test_single_step_routes_need_no_staging(src, snk):
    assert names(src, snk, staging={}) == EXPECTED[(src, snk)]


@pytest.mark.parametrize("src, snk", [(s, k) for s, k in itertools.product(SRC, SNK) if len(EXPECTED[(s, k)]) > 1])
def test_multi_step_routes_demand_staging(src, snk):
    with pytest.raises(RouteError, match="staging.uri is required"):
        names(src, snk, staging={})


def test_postgres_to_postgres_can_stage_in_s3():
    assert names("postgres", "postgres", {"uri": "s3://stg/x"}) == ["extract", "load"]


def test_bigquery_cannot_stage_in_s3():
    with pytest.raises(RouteError, match="must be on gcs"):
        names("postgres", "bigquery", {"uri": "s3://stg/x"})


def test_bigquery_sql_to_files_needs_a_temp_table_and_adds_a_query_step():
    with pytest.raises(RouteError, match="temp_table"):
        names("bigquery", "gcs", source={"sql": "select 1"})
    assert names("bigquery", "s3", source={"sql": "select 1", "temp_table": "p.d.tmp"}) == ["query", "extract", "copy"]


def test_staging_format_follows_the_files_that_are_copied():
    stage = plan("t", "s3", {"uri": "s3://raw/a/*.parquet"}, "bigquery", SNK["bigquery"], STAGING)
    assert [a.name for a in stage] == ["copy", "load"]          # parquet is kept through the bridge


# ---- legacy rows ----
def test_legacy_pg_to_bq_gets_json_staging_from_its_old_keys():
    task = {"task_type": "pg_to_bq", "source_config": {"conn_id": "pg", "sql": "x", "staging_bucket": "stg",
                                                          "staging_prefix": "p"}, "sink_config": {"table": "a.b.c"}}
    r = resolve(task)
    assert (r.source_type, r.sink_type, r.staging) == ("postgres", "bigquery", {"uri": "gs://stg/p", "format": "json"})
    assert [a.name for a in plan("t", r.source_type, r.source, r.sink_type, r.sink, r.staging)] == ["extract", "load"]


@pytest.mark.parametrize("legacy, pair", [("gcs_to_bq", ("gcs", "bigquery")), ("bq_to_bq", ("bigquery", "bigquery")),
                                          ("bq_to_files", ("bigquery", "gcs"))])
def test_legacy_task_types_map_to_a_source_and_sink(legacy, pair):
    r = resolve({"task_type": legacy})
    assert (r.source_type, r.sink_type) == pair


def test_new_rows_ignore_task_type():
    r = resolve({"task_type": "transfer", "source_type": "s3", "sink_type": "postgres", "source_config": {"a": 1}})
    assert (r.source_type, r.sink_type, r.source) == ("s3", "postgres", {"a": 1})


# ---- helpers ----
def test_formats():
    assert normalize_format("NEWLINE_DELIMITED_JSON") == "json" and normalize_format("PARQUET") == "parquet"
    assert infer_format("a/b/*.parquet") == "parquet" and infer_format("a/b/") is None
    with pytest.raises(RouteError):
        normalize_format("xml")


def test_folders_and_prefixes():
    assert folder_of("orders/*.csv") == "orders/" and folder_of("exports/daily/") == "exports/daily/"
    assert folder_of("exports/a.csv") == "exports/" and folder_of("*.csv") == ""
    assert literal_prefix("a/b-*.csv") == "a/b-"


def test_sink_folder_gets_part_files_and_format_is_inferred():
    loc = SINKS["s3"].location({"uri": "s3://b/out/"})
    assert (loc.patterns, loc.format) == (("out/part-*.csv",), "csv")
    loc = SINKS["gcs"].location({"bucket": "b", "prefix": "out", "format": "NEWLINE_DELIMITED_JSON"})
    assert (loc.patterns, loc.format) == (("out/part-*.json",), "json")


def test_source_files_accept_uri_or_bucket_and_objects():
    a = SOURCES["gcs"].location({"bucket": "raw", "objects": ["a/*.csv", "b/*.csv"]})
    b = SOURCES["gcs"].location({"uri": "gs://raw/a/*.parquet"})
    assert a.patterns == ("a/*.csv", "b/*.csv") and a.format == "csv"
    assert (b.bucket, b.patterns, b.format) == ("raw", ("a/*.parquet",), "parquet")
