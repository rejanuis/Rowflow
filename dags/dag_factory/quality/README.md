# Quality monitoring

Checks run in **gate tasks** that are the last task of a task group and of the DAG. A group or DAG cannot be marked successful while a blocking check in its gate fails.

```
group ingest:   [orders_gcs] -> [orders_gcs_quality]   (blocking check: daily_mart waits for it)
                [multi_tables]
                group ingest_pg: [customers_pg: extract -> load] -> [quality_check]
mart:           [daily_mart] -> [quality_check]
DAG:            ... everything ... -> [dag_quality_gate]
```

A gate exists only where at least one check runs there. Nothing is added to DAGs without checks.

## Where a check runs

Rows in `quality_check_config`:

| scope | checks | runs in |
|---|---|---|
| `task` | the sink of `task_id` (or an explicit `target`) | `blocking = true`: a task `<task_id>_quality` right after the task, and downstream tasks wait for it. Otherwise: the gate `quality_check` of the task's group (the DAG gate for tasks without a group) |
| `group` | an explicit `target` | the gate `quality_check` of that group |
| `dag` | an explicit `target` | `dag_quality_gate`, after everything |

For a mapped task, a task-scope check runs once per mapping entry (`check_id[0]`, `check_id[1]`, ...).

## Check types

| `check_type` | Target | params |
|---|---|---|
| `row_count` | table | min_rows (default 1), max_rows, where |
| `not_null` | table | **columns**, max_null_ratio (default 0), where |
| `unique` | table | **columns**, max_duplicates (default 0), where |
| `freshness` | table | **column**, **max_age_hours**, where |
| `custom_sql` | bigquery / postgres connection | **sql** returning one value, plus equals, min or max (none: must be truthy) |
| `files` | gcs / s3 location | min_files (default 1), max_files, min_total_bytes, max_age_hours |

Targets: `{"type":"bigquery","table":"p.d.t","conn_id":"..."}`, `{"type":"postgres","table":"public.t","conn_id":"pg"}`, `{"type":"gcs"|"s3","uri":"gs://bucket/path/*.csv"}`. A task-scope check without `target` uses the task's sink, so a `row_count` on an S3 sink is rejected at sync time (use `files`).

`where` and `sql` must be a single statement (no `;`); column names are restricted to letters, digits and underscore.

## Failure policy

`on_fail`: `fail` (default) fails the gate; `warn` logs the result and lets the DAG continue. All checks of a gate always run, and the report lists every result in the task log; the results are also returned as the task's XCom. A failed check raises `AirflowFailException` (no retries, the data is bad); a check that could not be evaluated (connection, permissions, bad SQL) fails the task normally and is retried once.

Results are logged and stored as XCom only. DAG code never connects to the config database, so there is no results table; export XCom or task logs to your monitoring if you need history.

```sql
INSERT INTO quality_check_config(dag_id, check_id, scope, task_id, check_type, params, blocking) VALUES
 ('sales_daily','orders_not_empty','task','orders_gcs','row_count','{"min_rows":1}', TRUE);
INSERT INTO quality_check_config(dag_id, check_id, scope, group_id, check_type, params, target, on_fail) VALUES
 ('sales_daily','mart_fresh','group','mart','freshness','{"column":"order_ts","max_age_hours":30}',
  '{"type":"bigquery","table":"proj.mart.daily"}','warn');
```

## Add a check type

Add a `CheckSpec` to `CHECKS` in `checks.py` (`validate(params)` and `run(params, target, runner) -> Outcome`). It is pure Python and unit-testable with a fake runner (see `tests/test_quality.py`).
