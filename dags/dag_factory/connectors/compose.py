"""The route planner: combines ANY source with ANY sink. Pure Python until an Action is built.

    source kind  sink kind   plan
    -----------  ---------   -------------------------------------------------------------------------
    database     files       extract into the sink location (+ copy when the source cannot write there)
    files        database    load straight from the source location (+ copy when the sink cannot read it)
    database     database    extract into a staging area, then load from it
    files        files       copy
    same system with a direct route (bigquery -> bigquery): one query job, no staging

Staging area = task-level `staging_config`: {"uri": "gs://bucket/path" | "s3://bucket/path", "format": "parquet"}.
Run and task are appended: <uri>/<ds_nodash>/<task_id>/part-*.<format>
"""
from __future__ import annotations

import dataclasses
from typing import NamedTuple

from . import get_sink, get_source
from .base import (DEFAULT_CONN, Action, FileLocation, RouteError, Step, normalize_format, parse_uri,
                   python_operator)


class Resolved(NamedTuple):
    source_type: str
    sink_type: str
    source: dict
    sink: dict
    staging: dict


def resolve(task: dict) -> Resolved:
    """The source / sink part of a task_config row (as found in the DAG payload)."""
    source_type, sink_type = task.get("source_type"), task.get("sink_type")
    if not (source_type and sink_type):
        raise RouteError("source_type and sink_type are required")
    return Resolved(source_type, sink_type, dict(task.get("source_config") or {}),
                    dict(task.get("sink_config") or {}), dict(task.get("staging_config") or {}))


def _staging(task_id: str, staging: dict, allowed: tuple[str, ...], what: str, fmt: str | None = None) -> FileLocation:
    uri = staging.get("uri")
    if not uri:
        raise RouteError(f"staging.uri is required to move data {what}: a {' or '.join(allowed)} location, "
                         f"e.g. {'gs' if allowed[0] == 'gcs' else 's3'}://bucket/staging")
    medium, bucket, key = parse_uri(uri, key="staging.uri")
    if medium not in allowed:
        raise RouteError(f"staging.uri must be on {' or '.join(allowed)} to move data {what}, got {uri!r}")
    fmt = fmt or normalize_format(staging.get("format"), "staging.format", default="parquet")
    base = key.strip("/")
    path = (base + "/" if base else "") + "{{ ds_nodash }}/" + task_id
    return FileLocation(medium=medium, bucket=bucket, patterns=(f"{path}/part-*.{fmt}",), format=fmt,
                        conn_id=staging.get("conn_id") or DEFAULT_CONN[medium])


def _copy(src: FileLocation, dst: FileLocation) -> Action:
    def build() -> Step:
        from .. import runtime
        return Step(None, python_operator(), {"op_kwargs": {"source": src.as_dict(), "dest": dst.as_dict()}},
                    fixed={"python_callable": runtime.copy_objects})
    return Action("copy", build)


def plan(task_id: str, source_type: str, source: dict, sink_type: str, sink: dict,
         staging: dict | None = None) -> list[Action]:
    """The ordered steps that move data from source to sink. Raises RouteError when it cannot be done."""
    src, snk = get_source(source_type), get_sink(sink_type)
    errors = src.validate(source) + snk.validate(sink)
    if errors:
        raise RouteError("; ".join(dict.fromkeys(errors)))
    staging = staging or {}
    route = f"{source_type} -> {sink_type}"

    if snk.system in src.direct:                                           # e.g. bigquery -> bigquery
        return src.direct[snk.system](task_id, source, sink)

    if src.kind == "files" and snk.kind == "files":
        return [_copy(src.location(source), snk.location(sink))]

    if src.kind == "files":                                                # files -> database
        loc = src.location(source)
        if loc.medium in snk.mediums:
            return snk.load(task_id, loc, sink)
        stage = dataclasses.replace(_staging(task_id, staging, snk.mediums, f"for {route}", fmt=loc.format),
                                    skip_leading_rows=loc.skip_leading_rows)
        return [_copy(loc, stage), *snk.load(task_id, stage, sink)]

    if snk.kind == "files":                                                # database -> files
        dest = snk.location(sink)
        if dest.medium in src.mediums:
            return src.extract(task_id, source, dest)
        stage = _staging(task_id, staging, src.mediums, f"for {route}", fmt=dest.format)
        return [*src.extract(task_id, source, stage), _copy(stage, dest)]

    common = tuple(m for m in src.mediums if m in snk.mediums)             # database -> database
    if not common:
        raise RouteError(f"{route}: no file medium that both sides support")
    stage = _staging(task_id, staging, common, f"for {route}")
    return [*src.extract(task_id, source, stage), *snk.load(task_id, stage, sink)]


def route_errors(task_id: str, source_type: str, source: dict, sink_type: str, sink: dict,
                 staging: dict | None = None) -> tuple[list[str], int]:
    """(errors, number of steps) without building any operator."""
    try:
        return [], len(plan(task_id, source_type, source, sink_type, sink, staging))
    except RouteError as e:
        return [str(e)], 0
