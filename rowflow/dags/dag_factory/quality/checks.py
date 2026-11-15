"""Quality check types: what each one needs and how it is evaluated. Pure Python, no Airflow.

A check runs against a *target*:   {"type": "bigquery" | "postgres", "table": ..., "conn_id": ...}      (sql checks)
                                   {"type": "gcs" | "s3", "bucket": ..., "patterns": [...], ...}      (file checks)
and is evaluated with a *runner* (quality/runners.py) that offers  first(sql) -> row  or  files() -> [FileInfo].
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Callable, NamedTuple

from ..connectors.base import BQ_TABLE_RE, PG_TABLE_RE

SQL_SYSTEMS = ("bigquery", "postgres")
FILE_SYSTEMS = ("gcs", "s3")
COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class Outcome(NamedTuple):
    ok: bool
    observed: Any
    message: str


@dataclass(frozen=True)
class CheckSpec:
    name: str
    kind: str                                         # "sql" | "files"
    description: str
    validate: Callable[[dict], list[str]]             # params -> errors
    run: Callable[[dict, dict, Any], Outcome]         # (params, target, runner) -> Outcome
    needs_table: bool = True                          # sql checks only


def _now() -> datetime:                               # a seam for tests
    return datetime.now(timezone.utc)


# ---- parameter validation helpers ----
def _number(params: dict, key: str, errors: list[str], *, minimum: float = 0, maximum: float | None = None) -> None:
    value = params.get(key)
    if value is None:
        return
    ok = isinstance(value, (int, float)) and not isinstance(value, bool) and value >= minimum
    if ok and maximum is not None:
        ok = value <= maximum
    if not ok:
        bound = f">= {minimum}" + (f" and <= {maximum}" if maximum is not None else "")
        errors.append(f"{key} must be a number {bound}, got {value!r}")


def _columns(params: dict, errors: list[str]) -> None:
    cols = params.get("columns")
    if not (isinstance(cols, list) and cols and all(isinstance(c, str) and COLUMN_RE.match(c) for c in cols)):
        errors.append("columns must be a non-empty list of column names (letters, digits, underscore)")


def _fragment(params: dict, key: str, errors: list[str], *, allow_comments: bool = False) -> None:
    value = params.get(key)
    if value is None:
        return
    if not (isinstance(value, str) and value.strip()):
        errors.append(f"{key} must be a non-empty string")
    elif ";" in value or (not allow_comments and ("--" in value or "/*" in value)):
        errors.append(f"{key} must be a single SQL expression without ';' or comments")


def _bounds(params: dict, errors: list[str], lo: str, hi: str) -> None:
    _number(params, lo, errors)
    _number(params, hi, errors)
    low, high = params.get(lo), params.get(hi)
    if isinstance(low, (int, float)) and isinstance(high, (int, float)) and low > high:
        errors.append(f"{lo} must not exceed {hi}")


# ---- sql helpers ----
def table_error(system: str, table) -> list[str]:
    pattern, shape = (BQ_TABLE_RE, "project.dataset.table") if system == "bigquery" else (PG_TABLE_RE, "[schema.]table")
    ok = isinstance(table, str) and pattern.match(table)
    return [] if ok else [f"target.table must look like {shape}, got {table!r}"]


def _from(target: dict) -> str:
    return f"`{target['table']}`" if target["type"] == "bigquery" else target["table"]


def _where(params: dict) -> str:
    return f" WHERE ({params['where']})" if params.get("where") else ""


def _range(low, high) -> str:
    return f">= {low}" if high is None else f"{low}..{high}"


def _age_hours(value) -> float | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if isinstance(value, date) and not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return (_now() - value).total_seconds() / 3600


# ---- row_count ----
def _row_count_validate(p: dict) -> list[str]:
    errors: list[str] = []
    _bounds(p, errors, "min_rows", "max_rows")
    _fragment(p, "where", errors)
    return errors


def _row_count_run(p, target, runner) -> Outcome:
    n = int(runner.first(f"SELECT COUNT(*) FROM {_from(target)}{_where(p)}")[0])
    low, high = p.get("min_rows", 1), p.get("max_rows")
    return Outcome(n >= low and (high is None or n <= high), n, f"{n} rows (expected {_range(low, high)})")


# ---- not_null ----
def _not_null_validate(p: dict) -> list[str]:
    errors: list[str] = []
    _columns(p, errors)
    _number(p, "max_null_ratio", errors, maximum=1)
    _fragment(p, "where", errors)
    return errors


def _not_null_run(p, target, runner) -> Outcome:
    cols = p["columns"]
    nulls = ", ".join(f"SUM(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END)" for c in cols)
    row = runner.first(f"SELECT COUNT(*), {nulls} FROM {_from(target)}{_where(p)}")
    total, counts = int(row[0]), [int(v or 0) for v in row[1:]]
    limit = p.get("max_null_ratio", 0)
    ratios = {c: (n / total if total else 0.0) for c, n in zip(cols, counts)}
    bad = {c: r for c, r in ratios.items() if r > limit}
    detail = ", ".join(f"{c}: {r:.1%} null" for c, r in ratios.items())
    return Outcome(not bad, {c: round(r, 6) for c, r in ratios.items()}, f"{detail} (allowed {limit:.1%})")


# ---- unique ----
def _unique_validate(p: dict) -> list[str]:
    errors: list[str] = []
    _columns(p, errors)
    _number(p, "max_duplicates", errors)
    _fragment(p, "where", errors)
    return errors


def _unique_run(p, target, runner) -> Outcome:
    cols = ", ".join(p["columns"])
    sql = (f"SELECT COUNT(*) FROM (SELECT 1 FROM {_from(target)}{_where(p)} "
           f"GROUP BY {cols} HAVING COUNT(*) > 1) d")
    dupes, limit = int(runner.first(sql)[0]), p.get("max_duplicates", 0)
    return Outcome(dupes <= limit, dupes, f"{dupes} duplicated key(s) on ({cols}) (allowed {limit})")


# ---- freshness ----
def _freshness_validate(p: dict) -> list[str]:
    errors: list[str] = []
    if not (isinstance(p.get("column"), str) and COLUMN_RE.match(p["column"])):
        errors.append("column must be a column name")
    if p.get("max_age_hours") is None:
        errors.append("missing max_age_hours")
    _number(p, "max_age_hours", errors)
    _fragment(p, "where", errors)
    return errors


def _freshness_run(p, target, runner) -> Outcome:
    newest = runner.first(f"SELECT MAX({p['column']}) FROM {_from(target)}{_where(p)}")[0]
    age = _age_hours(newest)
    if age is None:
        return Outcome(False, None, f"no values in {p['column']}")
    return Outcome(age <= p["max_age_hours"], round(age, 2),
                   f"newest {p['column']} is {age:.1f}h old (allowed {p['max_age_hours']}h)")


# ---- custom_sql ----
def _custom_validate(p: dict) -> list[str]:
    errors: list[str] = []
    if not (isinstance(p.get("sql"), str) and p["sql"].strip()):
        errors.append("missing sql")
    else:
        _fragment(p, "sql", errors, allow_comments=True)
    for key in ("min", "max"):
        value = p.get(key)
        if value is not None and (isinstance(value, bool) or not isinstance(value, (int, float))):
            errors.append(f"{key} must be a number")
    return errors


def _num(value):
    return float(value) if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool) else value


def _custom_run(p, target, runner) -> Outcome:
    row = runner.first(p["sql"])
    value = _num(row[0]) if row else None
    if "equals" in p:
        ok, expect = value == _num(p["equals"]), f"= {p['equals']}"
    elif p.get("min") is not None or p.get("max") is not None:
        ok = (value is not None and (p.get("min") is None or value >= p["min"])
              and (p.get("max") is None or value <= p["max"]))
        expect = _range(p.get("min", "-inf"), p.get("max"))
    else:
        ok, expect = bool(value), "true"
    return Outcome(ok, value, f"query returned {value!r} (expected {expect})")


# ---- files ----
def _files_validate(p: dict) -> list[str]:
    errors: list[str] = []
    _bounds(p, errors, "min_files", "max_files")
    _number(p, "min_total_bytes", errors)
    _number(p, "max_age_hours", errors)
    return errors


def _files_run(p, target, runner) -> Outcome:
    files = runner.files()
    count, total = len(files), sum(f.size for f in files)
    low, high = p.get("min_files", 1), p.get("max_files")
    problems, parts = [], [f"{count} file(s), {total} bytes"]
    if count < low or (high is not None and count > high):
        problems.append(f"file count {count} not in {_range(low, high)}")
    if total < p.get("min_total_bytes", 0):
        problems.append(f"total size {total} < {p['min_total_bytes']} bytes")
    if p.get("max_age_hours") is not None:
        stamps = [f.updated for f in files if f.updated]
        age = min((_age_hours(s) for s in stamps), default=None)
        parts.append("no timestamps" if age is None else f"newest {age:.1f}h old")
        if age is None or age > p["max_age_hours"]:
            problems.append(f"newest file older than {p['max_age_hours']}h")
    return Outcome(not problems, {"files": count, "bytes": total}, "; ".join(problems) or ", ".join(parts))


CHECKS: dict[str, CheckSpec] = {s.name: s for s in (
    CheckSpec("row_count", "sql", "Row count within bounds (default: at least 1 row).", _row_count_validate, _row_count_run),
    CheckSpec("not_null", "sql", "Columns have no NULLs (or at most max_null_ratio).", _not_null_validate, _not_null_run),
    CheckSpec("unique", "sql", "No duplicated keys over the given columns.", _unique_validate, _unique_run),
    CheckSpec("freshness", "sql", "The newest value of a timestamp column is recent enough.", _freshness_validate,
              _freshness_run),
    CheckSpec("custom_sql", "sql", "A query returning one value, compared with equals / min / max (or truthy).",
              _custom_validate, _custom_run, needs_table=False),
    CheckSpec("files", "files", "File count, total size and age at a GCS / S3 location.", _files_validate, _files_run),
)}
