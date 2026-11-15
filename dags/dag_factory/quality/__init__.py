"""Quality monitoring: checks that run in gate tasks at the end of a task group and at the end of the DAG.

    scope   target of the check                              runs
    -----   ------------------------------------------      ----------------------------------------------
    task    the task's sink (or an explicit `target`)        group gate, or right after the task if blocking
    group   explicit `target`                                gate at the end of that group
    dag     explicit `target`                                gate at the very end of the DAG

A gate task exists only where at least one check runs. It is the last task of its group (or of the DAG), so the
group / DAG cannot be marked successful while a blocking check fails. Everything here is pure Python except
gate_step(); see checks.py for the check types.
"""
from __future__ import annotations

import re
from typing import NamedTuple

from ..connectors import get_sink
from ..connectors.base import DEFAULT_CONN, RouteError, Step, parse_uri, python_operator
from ..connectors.compose import resolve
from .checks import CHECKS, FILE_SYSTEMS, SQL_SYSTEMS, table_error

ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,250}$")
GROUP_GATE_ID = "quality_check"
DAG_GATE_ID = "dag_quality_gate"
SCOPES = ("task", "group", "dag")
ON_FAIL = ("fail", "warn")


def inline_id(task_id: str) -> str:
    """Task id of the check that runs right after a task (for blocking task checks)."""
    return f"{task_id}_quality"


class QualityPlan(NamedTuple):
    inline: dict[str, list[dict]]        # task_id  -> checks that run right after that task
    groups: dict[str, list[dict]]        # group_id -> checks that run in that group's gate
    dag: list[dict]                      # checks that run in the DAG gate


# ---- targets ----
def normalize_target(raw) -> dict:
    """{"type": ..., ...} as written in a check row -> the canonical target dict."""
    if not isinstance(raw, dict) or raw.get("type") not in (*SQL_SYSTEMS, *FILE_SYSTEMS):
        raise RouteError(f"target.type must be one of {', '.join((*SQL_SYSTEMS, *FILE_SYSTEMS))}")
    kind = raw["type"]
    if kind in FILE_SYSTEMS:
        if raw.get("uri"):
            _, bucket, key = parse_uri(raw["uri"], want=kind, key="target.uri")
            patterns = [key]
        elif raw.get("bucket"):
            patterns = list(raw.get("patterns") or [raw.get("prefix", "")])
            bucket = raw["bucket"]
        else:
            raise RouteError("target needs uri (or bucket and patterns)")
        return {"type": kind, "bucket": bucket, "patterns": patterns, "conn_id": raw.get("conn_id") or DEFAULT_CONN[kind]}
    conn = raw.get("conn_id") or ("google_cloud_default" if kind == "bigquery" else None)
    if not conn:
        raise RouteError("target.conn_id is required for postgres")
    return {"type": kind, "table": raw.get("table"), "conn_id": conn}


def sink_target(sink_type: str, sink: dict) -> dict:
    """The place a task writes to, as a check target."""
    endpoint = get_sink(sink_type)
    if endpoint.kind == "files":
        loc = endpoint.location(sink)
        return {"type": loc.medium, "bucket": loc.bucket, "patterns": list(loc.patterns), "conn_id": loc.conn_id}
    return normalize_target({"type": sink_type, "table": sink.get("table"), "conn_id": sink.get("conn_id")})


def _target_errors(spec, target: dict) -> list[str]:
    kind = target["type"]
    if spec.kind == "sql" and kind not in SQL_SYSTEMS:
        return [f"{spec.name} needs a table target (bigquery or postgres), not {kind}"]
    if spec.kind == "files" and kind not in FILE_SYSTEMS:
        return [f"{spec.name} needs a file target (gcs or s3), not {kind}"]
    if spec.kind == "sql" and spec.needs_table:
        return table_error(kind, target.get("table"))
    return []


# ---- expansion: one pass used for both validation and planning ----
def _expand(cfg: dict):
    errors: list[str] = []
    instances: list[tuple[tuple, dict]] = []                      # ((where, key), check instance)
    rows = cfg.get("quality_checks") or []
    tasks = {t["task_id"]: t for t in cfg.get("tasks", [])}
    group_ids = {g["group_id"] for g in cfg.get("groups", [])}
    seen: set[str] = set()
    inline_tasks: set[str] = set()

    for row in rows:
        cid = row.get("check_id", "")
        problems: list[str] = []
        if not ID_RE.match(str(cid)):
            problems.append("invalid check_id")
        if cid in seen:
            problems.append("duplicate check_id")
        seen.add(cid)
        scope, ctype = row.get("scope"), row.get("check_type")
        if scope not in SCOPES:
            problems.append(f"scope must be one of {', '.join(SCOPES)}")
        spec = CHECKS.get(ctype)
        if spec is None:
            problems.append(f"unknown check_type '{ctype}' (available: {', '.join(CHECKS)})")
        if row.get("on_fail", "fail") not in ON_FAIL:
            problems.append(f"on_fail must be one of {', '.join(ON_FAIL)}")
        params = row.get("params") or {}
        if not isinstance(params, dict):
            problems.append("params must be an object")
            params = {}
        if row.get("blocking") and scope != "task":
            problems.append("blocking is only possible for scope 'task'")
        if scope == "task" and row.get("task_id") not in tasks:
            problems.append(f"unknown task '{row.get('task_id')}'")
        if scope == "group" and row.get("group_id") not in group_ids:
            problems.append(f"unknown group '{row.get('group_id')}'")
        if scope in ("group", "dag") and not row.get("target"):
            problems.append(f"scope '{scope}' needs a target")
        if problems or spec is None:
            errors += [f"check {cid}: {m}" for m in problems]
            continue

        # targets: explicit, or the sink of the task (one per mapping entry)
        targets: list[dict] = []
        try:
            if row.get("target"):
                targets = [normalize_target(row["target"])]
            else:
                task = tasks[row["task_id"]]
                resolved = resolve(task)
                for entry in task.get("mapping") or [{}]:
                    targets.append(sink_target(resolved.sink_type, {**resolved.sink, **entry.get("sink", {})}))
        except RouteError as e:
            errors.append(f"check {cid}: {e}")
            continue
        bad = [m for t in targets for m in _target_errors(spec, t)] + spec.validate(params)
        if bad:
            errors += [f"check {cid}: {m}" for m in dict.fromkeys(bad)]
            continue

        if scope == "task":
            group = tasks[row["task_id"]].get("group_id")
            if row.get("blocking"):
                where = ("inline", row["task_id"])
                inline_tasks.add(row["task_id"])
            else:
                where = ("group", group) if group else ("dag", None)
        elif scope == "group":
            where = ("group", row["group_id"])
        else:
            where = ("dag", None)
        for i, target in enumerate(targets):
            instances.append((where, {"check_id": cid if len(targets) == 1 else f"{cid}[{i}]", "check_type": ctype,
                                      "scope": scope, "params": params, "target": target,
                                      "on_fail": row.get("on_fail", "fail")}))

    reserved = {GROUP_GATE_ID, DAG_GATE_ID, *(inline_id(t) for t in inline_tasks)}
    errors += [f"task_id '{t}' collides with a generated quality task" for t in tasks if t in reserved]
    return errors, instances


def validate(cfg: dict) -> list[str]:
    """Error messages for the quality_checks of a DAG payload (empty list = valid)."""
    return _expand(cfg)[0]


def plan_checks(cfg: dict) -> QualityPlan:
    """Which checks run where. Assumes validate() passed."""
    _, instances = _expand(cfg)
    inline: dict[str, list[dict]] = {}
    groups: dict[str, list[dict]] = {}
    dag: list[dict] = []
    for (where, key), check in instances:
        if where == "inline":
            inline.setdefault(key, []).append(check)
        elif where == "group":
            groups.setdefault(key, []).append(check)
        else:
            dag.append(check)
    return QualityPlan(inline, groups, dag)


def gate_step(label: str, checks: list[dict]) -> Step:
    """The operator that evaluates `checks`. Imports Airflow, so call it only while building a DAG."""
    from .gate import run_quality_gate
    return Step(None, python_operator(), {"op_kwargs": {"label": label, "checks": checks}},
                fixed={"python_callable": run_quality_gate})
