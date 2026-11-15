"""Pure-Python validation (no Airflow imports), shared by the sync job and the DAG generator.

Generic rules live here (ids, groups, dependency graph). Rules for each source / sink live in
connectors/<system>.py, the planner that combines them in connectors/compose.py, and the rules for
quality checks in quality/.
"""
import re
from graphlib import CycleError, TopologicalSorter

from . import quality
from .connectors.base import RouteError
from .connectors.compose import resolve, route_errors

ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,250}$")
ALLOWED_PARAMS = {"retries", "pool", "retry_delay_seconds"}


class ConfigError(ValueError):
    pass


def sort_groups(groups):
    """Parents first; raises on an unknown parent or a cycle in the group hierarchy."""
    by_id = {g["group_id"]: g for g in groups}
    graph = {}
    for gid, g in by_id.items():
        parent = g.get("parent_group")
        if parent and parent not in by_id:
            raise ConfigError(f"group '{gid}' has unknown parent '{parent}'")
        graph[gid] = {parent} if parent else set()
    try:
        return [by_id[i] for i in TopologicalSorter(graph).static_order()]
    except CycleError:
        raise ConfigError("cycle in task group hierarchy")


def _task_errors(task, group_ids):
    tid = task["task_id"]
    errors = []
    if not ID_RE.match(tid):
        errors.append(f"invalid task_id '{tid}'")
    if task.get("group_id") and task["group_id"] not in group_ids:
        errors.append(f"unknown group '{task['group_id']}'")
    bad = set(task.get("params", {})) - ALLOWED_PARAMS
    if bad:
        errors.append(f"disallowed params {sorted(bad)}")
    try:
        resolved = resolve(task)
    except RouteError as e:
        return [*errors, str(e)]

    mapping = task.get("mapping")
    if mapping is not None and not (isinstance(mapping, list) and all(isinstance(m, dict) for m in mapping)):
        return [*errors, "mapping must be a list of objects"]
    steps = 0
    for entry in mapping or [{}]:          # with mapping, every entry together with the base must be complete
        source = {**resolved.source, **entry.get("source", {})}
        sink = {**resolved.sink, **entry.get("sink", {})}
        route, steps = route_errors(tid, resolved.source_type, source, resolved.sink_type, sink, resolved.staging)
        errors += route
    if mapping and steps > 1:
        errors.append(f"mapping not supported for {resolved.source_type} -> {resolved.sink_type}: "
                      f"it needs {steps} steps, mapping works only for single-step routes")
    return list(dict.fromkeys(errors))


def _tasks_under(cfg):
    """{group_id: ids of the tasks in that group and in all groups below it}."""
    parent = {g["group_id"]: g.get("parent_group") for g in cfg.get("groups", [])}
    under = {gid: set() for gid in parent}
    for task in cfg.get("tasks", []):
        gid, seen = task.get("group_id"), set()
        while gid in parent and gid not in seen:               # walk up through the parents
            under[gid].add(task["task_id"])
            seen.add(gid)
            gid = parent[gid]
    return under


def _group_dependency_edges(cfg, graph):
    """Validate group-level dependencies and add them to `graph` as task edges (downstream -> its upstreams).

    "group A before group B" makes the last tasks of A upstream of the first tasks of B. Every task of A
    reaches one of its last tasks and every task of B is reachable from one of its first, so adding an edge
    between ALL tasks of both sides finds exactly the same cycles.
    """
    errs, under = [], _tasks_under(cfg)
    for dep in cfg.get("group_dependencies") or []:
        ends = {}
        for side in ("upstream", "downstream"):
            group, task = dep.get(f"{side}_group"), dep.get(f"{side}_task")
            if bool(group) == bool(task):
                errs.append(f"group dependency {dep}: set exactly one of {side}_group / {side}_task")
            elif group and group not in under:
                errs.append(f"group dependency: unknown group '{group}'")
            elif group and not under[group]:
                errs.append(f"group dependency: group '{group}' has no tasks")
            elif task and task not in graph:
                errs.append(f"group dependency: unknown/inactive task '{task}'")
            else:
                ends[side] = under[group] if group else {task}
        if not (dep.get("upstream_group") or dep.get("downstream_group")):
            errs.append(f"group dependency {dep}: task to task belongs in task_dependency")
        elif dep.get("upstream_group") == dep.get("downstream_group"):
            errs.append(f"group dependency: self dependency on group '{dep.get('upstream_group')}'")
        elif len(ends) == 2:
            for down in ends["downstream"]:
                graph[down].update(ends["upstream"])
    return errs


def validate(cfg):
    errs = []
    if not ID_RE.match(cfg.get("dag_id", "")):
        errs.append("invalid dag_id")
    tasks = cfg.get("tasks", [])
    if not tasks:
        errs.append("DAG has no active tasks")
    ids = [t["task_id"] for t in tasks]
    if len(ids) != len(set(ids)):
        errs.append("duplicate task_id")
    try:
        sort_groups(cfg.get("groups", []))
    except ConfigError as e:
        errs.append(str(e))
    group_ids = {g["group_id"] for g in cfg.get("groups", [])}
    for task in tasks:
        errs += [f"{task['task_id']}: {m}" for m in _task_errors(task, group_ids)]
    errs += quality.validate(cfg)                              # checks, their targets, generated task ids

    graph = {i: set() for i in ids}                            # upstream / downstream checks
    for dep in cfg.get("dependencies", []):
        up, down = dep["upstream"], dep["downstream"]
        if up not in graph or down not in graph:
            errs.append(f"dependency {up}->{down} references unknown/inactive task")
        elif up == down:
            errs.append(f"self dependency on {up}")
        else:
            graph[down].add(up)
    errs += _group_dependency_edges(cfg, graph)               # group-level edges, expanded to task edges
    try:
        TopologicalSorter(graph).prepare()
    except CycleError as e:
        errs.append(f"dependency cycle: {e.args[1]}")
    if errs:
        raise ConfigError("; ".join(errs))
