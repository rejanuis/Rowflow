"""Check evaluation with fake runners (no Airflow, no databases)."""
from datetime import datetime, timedelta, timezone

import pytest
from sample_payload import fresh

from dag_factory.quality import checks, gate, plan_checks
from dag_factory.storage import FileInfo

NOW = datetime(2026, 11, 14, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def frozen_now(monkeypatch):
    monkeypatch.setattr(checks, "_now", lambda: NOW)


class SqlRunner:
    def __init__(self, *rows):
        self.rows, self.sql = list(rows), []

    def first(self, sql):
        self.sql.append(sql)
        return self.rows.pop(0)


class FileRunnerFake:
    def __init__(self, files):
        self._files = files

    def files(self):
        return self._files


BQ = {"type": "bigquery", "table": "p.d.t", "conn_id": "g"}
PG = {"type": "postgres", "table": "public.t", "conn_id": "pg"}


def run(name, params, target, runner):
    return checks.CHECKS[name].run(params, target, runner)


def test_row_count_default_needs_one_row():
    assert run("row_count", {}, BQ, SqlRunner((5,))).ok
    out = run("row_count", {}, BQ, SqlRunner((0,)))
    assert not out.ok and out.observed == 0
    assert not run("row_count", {"max_rows": 3}, PG, SqlRunner((5,))).ok


def test_sql_is_quoted_for_each_dialect_and_where_is_applied():
    bq, pg = SqlRunner((1,)), SqlRunner((1,))
    run("row_count", {"where": "ds = '2026-01-01'"}, BQ, bq)
    run("row_count", {}, PG, pg)
    assert bq.sql == ["SELECT COUNT(*) FROM `p.d.t` WHERE (ds = '2026-01-01')"]
    assert pg.sql == ["SELECT COUNT(*) FROM public.t"]


def test_not_null_reports_each_column():
    out = run("not_null", {"columns": ["a", "b"]}, PG, SqlRunner((100, 0, 10)))
    assert not out.ok and out.observed == {"a": 0.0, "b": 0.1}
    assert run("not_null", {"columns": ["a", "b"], "max_null_ratio": 0.2}, PG, SqlRunner((100, 0, 10))).ok
    assert run("not_null", {"columns": ["a"]}, PG, SqlRunner((0, None))).ok       # empty table: no ratio to break


def test_unique_counts_duplicated_keys():
    runner = SqlRunner((3,))
    out = run("unique", {"columns": ["id", "day"]}, BQ, runner)
    assert not out.ok and out.observed == 3 and "GROUP BY id, day HAVING COUNT(*) > 1" in runner.sql[0]
    assert run("unique", {"columns": ["id"], "max_duplicates": 3}, BQ, SqlRunner((3,))).ok


@pytest.mark.parametrize("newest, ok", [
    (NOW - timedelta(hours=2), True), (NOW - timedelta(hours=30), False),
    ((NOW - timedelta(hours=2)).replace(tzinfo=None), True),                    # naive datetimes count as UTC
    ((NOW - timedelta(days=3)).date(), False), (None, False)])
def test_freshness(newest, ok):
    assert run("freshness", {"column": "ts", "max_age_hours": 24}, PG, SqlRunner((newest,))).ok is ok


def test_custom_sql_comparisons():
    assert run("custom_sql", {"sql": "x", "equals": 0}, PG, SqlRunner((0,))).ok
    assert not run("custom_sql", {"sql": "x", "equals": 0}, PG, SqlRunner((2,))).ok
    assert run("custom_sql", {"sql": "x", "min": 1, "max": 5}, PG, SqlRunner((3,))).ok
    assert not run("custom_sql", {"sql": "x", "min": 1}, PG, SqlRunner((None,))).ok
    assert run("custom_sql", {"sql": "x"}, PG, SqlRunner((True,))).ok
    assert not run("custom_sql", {"sql": "x"}, PG, SqlRunner((0,))).ok


def test_files_check_counts_sizes_and_age():
    target = {"type": "s3", "bucket": "b", "patterns": ["x/"], "conn_id": "c"}
    fresh_files = [FileInfo("x/a", 100, NOW - timedelta(hours=1)), FileInfo("x/b", 50, NOW - timedelta(hours=5))]
    assert run("files", {"min_files": 2, "min_total_bytes": 150, "max_age_hours": 2}, target, FileRunnerFake(fresh_files)).ok
    assert not run("files", {}, target, FileRunnerFake([])).ok
    out = run("files", {"max_age_hours": 0.5}, target, FileRunnerFake(fresh_files))
    assert not out.ok and "older than" in out.message
    assert not run("files", {"min_total_bytes": 1000}, target, FileRunnerFake(fresh_files)).ok


# ---- gate ----
def make(check_id, params, on_fail="fail", name="row_count", target=BQ):
    return {"check_id": check_id, "check_type": name, "scope": "dag", "params": params, "target": target, "on_fail": on_fail}


def test_run_checks_never_stops_at_the_first_failure_and_marks_errors():
    def runner_for(target):
        if target is PG:
            raise ConnectionError("db down")
        return SqlRunner((0,), (9,))
    results = gate.run_checks([make("empty", {}), make("broken", {}, target=PG), make("big", {"max_rows": 3})], runner_for)
    assert {r["check_id"]: r["status"] for r in results} == {"empty": "failed", "broken": "error", "big": "failed"}
    assert "ConnectionError: db down" in results[1]["message"]


def test_blocking_and_warn_semantics():
    runner = SqlRunner((0,), (0,))
    results = gate.run_checks([make("hard", {}), make("soft", {}, on_fail="warn")], lambda t: runner)
    assert [r["status"] for r in results] == ["failed", "failed"]
    assert [r["check_id"] for r in gate.blocking(results, "failed")] == ["hard"]
    text = gate.report("dag x", results)
    assert "[FAIL] hard" in text and "(warn only)" in text and "0/2 passed" in text


def test_results_are_json_serialisable():
    import json
    from decimal import Decimal
    results = gate.run_checks([make("c", {})], lambda t: SqlRunner((Decimal("3"),)))
    json.dumps(results)
    assert results[0]["observed"] == 3 and results[0]["target"] == "bigquery:p.d.t"


# ---- planning ----
def test_checks_are_assigned_to_the_right_gate():
    p = plan_checks(fresh())
    assert set(p.inline) == {"orders_gcs"}
    assert set(p.groups) == {"ingest_pg", "mart", "lake"}
    assert [c["check_id"] for c in p.dag] == ["export_present"]
    # a task check takes its target from the task's sink
    assert p.inline["orders_gcs"][0]["target"] == {"type": "bigquery", "table": "proj.raw.orders", "conn_id": "google_cloud_default"}
    lake = p.groups["lake"][0]["target"]
    assert (lake["type"], lake["bucket"], lake["patterns"]) == ("s3", "lake", ["orders/{{ ds_nodash }}/part-*.parquet"])
