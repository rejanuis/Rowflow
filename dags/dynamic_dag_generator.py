# airflow dag generator -- the ONE file that turns cached metadata into Airflow DAGs.
# It reads ONLY the metadata-cache (Redis) and never connects to the config database.
#
# Flow:  cache -> load_configs() -> build_dag() -> _build_task() -> connectors/compose.plan(source, sink)
# Any source can be combined with any sink: each system (postgres, bigquery, gcs, s3) is one module in
# dag_factory/connectors/, and the planner chains extract / copy / load steps between them.
# Quality gates (dag_factory/quality/) are added as the last task of a task group and of the DAG.
# Dependencies: task -> task (task_dependency) and group -> group / task <-> group (group_dependency).
import contextlib
import json
import logging
import os
import re
from datetime import datetime, timedelta

from airflow.sdk import DAG, TaskGroup
from dag_factory import quality
from dag_factory.connectors.compose import plan, resolve
from dag_factory.validation import sort_groups, validate

log = logging.getLogger(__name__)
N_SHARDS = int(os.environ.get("DAG_SHARDS", "1"))             # keep equal to the sync job's value


# ---- tasks ----
def _common_args(task):
    """Operator arguments shared by every task (from task_config.params)."""
    args = dict(task.get("params", {}))
    if "retry_delay_seconds" in args:
        args["retry_delay"] = timedelta(seconds=args.pop("retry_delay_seconds"))
    return args


def _steps(task_id, resolved, source, sink):
    """Plan the route and build its operators (Airflow providers are imported here, not at parse start)."""
    actions = plan(task_id, resolved.source_type, source, resolved.sink_type, sink, resolved.staging)
    return [action.build()._replace(name=action.name) for action in actions]


def _make(step, **extra):
    return step.operator(**{**(step.fixed or {}), **step.kwargs}, **extra)


def _build_task(task):
    """Create the Airflow object for one task_config row; returns the node to wire dependencies on."""
    task_id, common = task["task_id"], _common_args(task)
    resolved = resolve(task)                                   # source_type, sink_type, their configs, staging

    if task.get("mapping"):                                    # dynamic task mapping: one instance per entry
        steps = [_steps(task_id, resolved, {**resolved.source, **m.get("source", {})},
                        {**resolved.sink, **m.get("sink", {})})[0] for m in task["mapping"]]
        return steps[0].operator.partial(task_id=task_id, **(steps[0].fixed or {}), **common) \
            .expand_kwargs([s.kwargs for s in steps])

    steps = _steps(task_id, resolved, resolved.source, resolved.sink)
    if len(steps) == 1:                                        # the usual case: a single operator
        return _make(steps[0], task_id=task_id, **common)
    with TaskGroup(group_id=task_id) as group:                 # multi-step route: steps run in order
        previous = None
        for step in steps:
            operator = _make(step, task_id=step.name, **common)
            if previous:
                previous >> operator
            previous = operator
    return group


def _gate(task_id, label, checks):
    """A quality gate: evaluates the checks and fails (so its group / the DAG fails) when a blocking one does."""
    return _make(quality.gate_step(label, checks), task_id=task_id, retries=1, retry_delay=timedelta(minutes=2))


# ---- dags ----
def build_dag(cfg):
    """Create one DAG (groups, tasks, dependencies, quality gates) from a validated metadata payload."""
    validate(cfg)                                              # cycles, unknown refs, routes, quality checks
    owner = cfg["team_name"]
    with DAG(dag_id=cfg["dag_id"], schedule=cfg["schedule"], catchup=False,
             start_date=datetime.fromisoformat(cfg["start_date"]),
             max_active_runs=cfg["max_active_runs"],
             default_args={"owner": owner, **cfg.get("default_args", {})},
             description=cfg.get("description"),
             tags=[*cfg.get("tags", []), f"team:{owner}", f"project:{cfg['project_name']}"]) as dag:
        ordered = sort_groups(cfg["groups"])                   # parents first
        groups = {}
        for g in ordered:
            groups[g["group_id"]] = TaskGroup(g["group_id"], parent_group=groups.get(g.get("parent_group")))
        checks = quality.plan_checks(cfg)

        nodes, exits = {}, {}                                  # exits: what downstream tasks wait for
        members = {gid: [] for gid in groups}                  # direct children of each group ...
        root = []                                              # ... and of the DAG
        for task in cfg["tasks"]:
            task_id, gid = task["task_id"], task.get("group_id")
            with groups[gid] if gid else contextlib.nullcontext():
                node = nodes[task_id] = exits[task_id] = _build_task(task)
                if task_id in checks.inline:                   # blocking checks: downstream waits for them
                    exits[task_id] = _gate(quality.inline_id(task_id), f"task {task_id}", checks.inline[task_id])
                    node >> exits[task_id]
            (members[gid] if gid else root).append(exits[task_id])
        for g in ordered:
            parent = g.get("parent_group")
            (members[parent] if parent else root).append(groups[g["group_id"]])

        for dep in cfg["dependencies"]:                        # upstream -> downstream
            exits[dep["upstream"]] >> nodes[dep["downstream"]]

        for g in reversed(ordered):                            # children first, so a parent sees their gates
            gid = g["group_id"]
            if checks.groups.get(gid):
                with groups[gid]:
                    gate = _gate(quality.GROUP_GATE_ID, f"group {gid}", checks.groups[gid])
                for member in members[gid]:
                    member >> gate
        for dep in cfg.get("group_dependencies") or []:        # group-level edges, after the gates exist so a
            up = groups[dep["upstream_group"]] if dep.get("upstream_group") else exits[dep["upstream_task"]]
            down = groups[dep["downstream_group"]] if dep.get("downstream_group") else nodes[dep["downstream_task"]]
            up >> down                                         # group: its last tasks (incl. gate) -> first tasks
        if checks.dag:                                         # last task of the DAG
            gate = _gate(quality.DAG_GATE_ID, f"dag {cfg['dag_id']}", checks.dag)
            for member in root:
                member >> gate
    return dag


# ---- metadata-cache ----
def load_configs():
    """Read this shard's DAG payloads from Redis, sorted so output is deterministic."""
    import redis
    match = re.search(r"_(\d+)\.py$", __file__)                # optional shard copy: dynamic_dag_generator_07.py
    if N_SHARDS > 1 and not match:
        raise RuntimeError("DAG_SHARDS > 1: copy this file as dynamic_dag_generator_00..NN.py")
    shard = int(match.group(1)) if match else 0
    client = redis.Redis.from_url(os.environ["CONFIG_CACHE_URL"], socket_timeout=5)
    raw = client.hgetall(f"metadata:dags:{shard}")
    if not raw:
        raise RuntimeError(f"metadata-cache empty for shard {shard}: trigger the metadata_sync DAG in the Airflow UI")
    return [json.loads(value) for _, value in sorted(raw.items())]


def generate(module_globals):
    """Build every DAG of this shard. A bad DAG is logged and skipped; the others still load."""
    for cfg in load_configs():
        try:
            module_globals[cfg["dag_id"]] = build_dag(cfg)     # module-level global => Airflow discovers it
        except Exception:
            log.exception("skipping DAG %s: invalid config", cfg.get("dag_id"))


generate(globals())
