"""Building blocks shared by every connector. Pure Python: no Airflow imports at module level.

A *connector* is one system (postgres, bigquery, gcs, s3). It can play two roles:

    SOURCE  where data is read from
    SINK    where data is written to

Roles come in two kinds, and the route planner (compose.py) combines any source with any sink from them:

    database   rows live in the system and need a file *staging* area to move in or out
               (postgres, bigquery). Provides extract() as a source or load() as a sink.
    files      the system IS a file location (gcs, s3). Provides location(); the files are the exchange medium.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable, NamedTuple

BQ_TABLE_RE = re.compile(r"^[\w-]+\.[\w-]+\.[\w$-]+$")           # project.dataset.table
PG_TABLE_RE = re.compile(r"^[A-Za-z_][\w$]*(\.[A-Za-z_][\w$]*)?$")  # [schema.]table
URI_RE = re.compile(r"^(gs|s3)://([^/]+)(?:/(.*))?$")
SCHEME_MEDIUM = {"gs": "gcs", "s3": "s3"}
DEFAULT_CONN = {"gcs": "google_cloud_default", "s3": "aws_default"}
SCHEME = {"gcs": "gs", "s3": "s3"}

FORMATS = ("csv", "json", "parquet", "avro")
_FORMAT_ALIASES = {"newline_delimited_json": "json", "ndjson": "json", "jsonl": "json"}
_EXT_FORMATS = {".csv": "csv", ".json": "json", ".jsonl": "json", ".ndjson": "json",
                ".parquet": "parquet", ".avro": "avro"}
BQ_FORMAT = {"csv": "CSV", "json": "NEWLINE_DELIMITED_JSON", "parquet": "PARQUET", "avro": "AVRO"}


class RouteError(ValueError):
    """A source/sink combination or its configuration cannot be turned into tasks."""


class Step(NamedTuple):
    """One operator to create. A route returns one Step (plain task) or several (wrapped in a TaskGroup).

    kwargs  arguments that may differ between dynamic-mapping entries (must be JSON serialisable)
    fixed   arguments identical for every entry, e.g. a python_callable (not serialised per entry)
    """
    name: str | None
    operator: type
    kwargs: dict
    fixed: dict | None = None


class Action(NamedTuple):
    """A planned step. Planning is pure Python; build() imports Airflow providers and returns the Step."""
    name: str
    build: Callable[[], Step]


def python_operator():
    """PythonOperator for runtime steps (Airflow 3 standard provider, Airflow 2 fallback)."""
    try:
        from airflow.providers.standard.operators.python import PythonOperator
    except ImportError:                                           # pragma: no cover (Airflow 2)
        from airflow.operators.python import PythonOperator
    return PythonOperator


# ---- formats ----
def normalize_format(value, key="format", default=None) -> str:
    raw = value if value not in (None, "") else default
    if raw is None:
        raise RouteError(f"{key} is required")
    fmt = _FORMAT_ALIASES.get(str(raw).lower(), str(raw).lower())
    if fmt not in FORMATS:
        raise RouteError(f"{key} must be one of {', '.join(FORMATS)}, got {value!r}")
    return fmt


def infer_format(pattern: str) -> str | None:
    for ext, fmt in _EXT_FORMATS.items():
        if pattern.lower().endswith(ext):
            return fmt
    return None


# ---- uris and patterns ----
def parse_uri(uri: str, want: str | None = None, key: str = "uri"):
    """gs://bucket/key or s3://bucket/key -> (medium, bucket, key). `want` pins the medium."""
    m = URI_RE.match(uri) if isinstance(uri, str) else None
    if not m:
        raise RouteError(f"{key} must start with gs:// or s3://, got {uri!r}")
    medium = SCHEME_MEDIUM[m.group(1)]
    if want and medium != want:
        raise RouteError(f"{key} must start with {SCHEME[want]}://, got {uri!r}")
    return medium, m.group(2), m.group(3) or ""


def has_wildcard(pattern: str) -> bool:
    return any(c in pattern for c in "*?[")


def literal_prefix(pattern: str) -> str:
    """Part of a pattern before its first wildcard (used to narrow object listings)."""
    for i, c in enumerate(pattern):
        if c in "*?[":
            return pattern[:i]
    return pattern


def folder_of(pattern: str) -> str:
    """Folder that a pattern lives in, with trailing slash ('' for the bucket root).

    orders/*.csv -> orders/    exports/daily/ -> exports/daily/    exports/a.csv -> exports/
    """
    if pattern.endswith("/"):
        return pattern
    base = literal_prefix(pattern)
    return base.rsplit("/", 1)[0] + "/" if "/" in base else ""


def finish_sink_key(key: str, fmt: str) -> str:
    """A folder (or empty key) becomes <folder>/part-*.<ext>; anything else is used as given."""
    if key == "" or key.endswith("/"):
        return f"{key}part-*.{fmt}"
    return key


@dataclass(frozen=True)
class FileLocation:
    """Where files live. Used as source, sink and staging area alike."""
    medium: str                       # gcs | s3
    bucket: str
    patterns: tuple[str, ...]         # keys / prefixes / wildcards (a sink has exactly one)
    format: str                       # csv | json | parquet | avro
    conn_id: str
    skip_leading_rows: int = 1        # csv header rows (used when loading into a database)

    @property
    def pattern(self) -> str:
        return self.patterns[0]

    def uri(self, pattern: str | None = None) -> str:
        return f"{SCHEME[self.medium]}://{self.bucket}/{pattern if pattern is not None else self.pattern}"

    def as_dict(self) -> dict:
        return {"medium": self.medium, "bucket": self.bucket, "patterns": list(self.patterns),
                "format": self.format, "conn_id": self.conn_id, "skip_leading_rows": self.skip_leading_rows}


# ---- endpoints ----
@dataclass(frozen=True)
class Endpoint:
    """One role (source or sink) of one system. Everything here is pure Python until an Action is built."""
    system: str
    role: str                                                     # "source" | "sink"
    kind: str                                                     # "database" | "files"
    description: str
    required: tuple[str, ...] = ()                                # config keys that must be present
    check: Callable[[dict], list[str]] | None = None              # extra rules, run when nothing is missing
    mediums: tuple[str, ...] = ()                                 # database kind: file media it reads/writes natively
    location: Callable[[dict], FileLocation] | None = None        # files kind
    extract: Callable[..., list[Action]] | None = None            # database source: (task_id, cfg, dest) -> actions
    load: Callable[..., list[Action]] | None = None               # database sink:   (task_id, src, cfg) -> actions
    direct: dict = field(default_factory=dict)                    # {sink system: handler} routes without staging
    settings: dict = field(default_factory=dict)                  # documentation / UI: {key: help text}

    def validate(self, cfg: dict) -> list[str]:
        errors = [f"missing {self.role}.{k}" for k in self.required if cfg.get(k) in (None, "", [])]
        if not errors and self.check:
            errors += self.check(cfg)
        return errors


# ---- small validators shared by the connectors ----
def bq_table_error(key: str, value) -> list[str]:
    ok = isinstance(value, str) and BQ_TABLE_RE.match(value)
    return [] if ok else [f"{key} must look like project.dataset.table, got {value!r}"]


def pg_table_error(key: str, value) -> list[str]:
    ok = isinstance(value, str) and PG_TABLE_RE.match(value)
    return [] if ok else [f"{key} must look like [schema.]table, got {value!r}"]


def choice_error(key: str, value, allowed: tuple[str, ...]) -> list[str]:
    return [] if value is None or value in allowed else [f"{key} must be one of {', '.join(allowed)}, got {value!r}"]


def text_error(key: str, value) -> list[str]:
    return [] if isinstance(value, str) and value.strip() else [f"{key} must be a non-empty string"]
