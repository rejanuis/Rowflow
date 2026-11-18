# Rowflow: architecture and design decisions

## Data flow

```mermaid
sequenceDiagram
  participant U as User / SQL / future UI
  participant P as Postgres (config DB)
  participant S as metadata_sync DAG
  participant R as Redis (metadata-cache)
  participant G as dynamic_dag_generator.py + connectors/ + quality/
  participant A as Airflow (processor, scheduler, workers)
  U->>P: INSERT / UPDATE pipeline rows
  Note over S: every 3 hours, or manual trigger
  S->>P: SELECT * FROM v_dag_metadata
  S->>S: validate each DAG
  S->>R: write only changed DAGs (atomic)
  A->>G: parse the file
  G->>R: read cached configs
  G-->>A: DAG, task group and task objects
```

## Decisions

| Decision | Why | Trade-off |
|---|---|---|
| **Separate config DB**, never the Airflow metastore | The metastore schema is internal and changes between versions | One more database to run and back up |
| **A cache between the DB and Airflow** | DAG files are parsed constantly, and Airflow 3 workers parse them again at every task start. Querying Postgres from DAG code would add load and make an outage break parsing | Redis becomes a dependency; changes appear after the next sync plus one parse |
| **A read-model view** (`v_dag_metadata`) | The sync runs one plain `SELECT`. The joins and JSON nesting live in SQL, where they can be tested and reused by a future API/UI | View changes need a migration |
| **One generator file, one module per system** | The generator only orchestrates (groups, dependencies, mapping, gates); each system (postgres, bigquery, gcs, s3) is one connector module, and `connectors/compose.py` plans the route between any source and sink | One file parses every DAG in its shard. Large installs should shard (see below) |
| **The generator stays in Python** | Rowflow builds on Airflow's Python provider operators (BigQuery, GCS, S3, Postgres), dynamic task mapping and the standard CLI. Airflow 3.4's Go, Java and TypeScript Dag authoring is experimental, and a Dag declared in Go cannot use provider operators, dynamic task mapping, assets or setup and teardown tasks, and some CLI commands skip it | A Go generator would start faster, but parse time is not the bottleneck (measured: after a one-time import of about 3 s, each extra 15-task DAG costs about 6 ms) and every data-movement step would have to be rewritten in Go |
| **Validate in the sync, again in the generator** | Bad configs never reach Airflow, and the generator is still defended if the cache is edited by hand | Validation code is shared by both, so it must stay free of Airflow imports |
| **Last good version wins** | One broken config must not remove a working DAG | A bad edit can go unnoticed unless you watch the `report` task |
| **Delta writes with content hashes** | Unchanged DAGs are untouched, so Airflow 3 does not create new DAG versions every sync | Requires deterministic output (sorted keys and lists) |
| **Sync as an Airflow DAG**, with a CLI fallback | Visible in the UI, schedulable, triggerable by clicking | If Airflow is down nothing syncs; the CLI covers that |
| **Files are the exchange medium between systems** | Any source can feed any sink without pairwise code: databases extract to / load from files, and file locations are endpoints themselves. N systems need N modules, not N×N | Database → database moves data twice (needs a staging area); BigQuery and S3 need a GCS hop |
| **Quality gates as ordinary tasks** | A gate is the last task of a group / DAG, so Airflow's own state rules keep the group / DAG from succeeding when it fails; no custom success logic | A gate exists only where checks are configured; results live in logs and XCom, not a table, because DAG code never touches the config database |
| **No secrets in config tables** | Rows store Airflow connection IDs only | Connections must exist in Airflow |

## Scaling note

Airflow parses a file in one process, and workers re-parse it per task. A single generator file is fine for hundreds of DAGs. For thousands, set `DAG_SHARDS=N` and copy the file as `dynamic_dag_generator_00..NN.py`; each copy builds only its shard. Measure before relying on it: [docs/OPERATIONS.md](OPERATIONS.md#8-scaling-to-thousands-of-dags).

## Failure modes

| What fails | Result | Recovery |
|---|---|---|
| Config DB down | Sync fails and retries; Airflow keeps running from the cache | Fix the DB; sync again |
| Redis down or empty | Generator raises an import error; existing DAG definitions are not refreshed | Restore Redis (enable persistence), then run `metadata_sync` |
| Invalid DAG config | `report` task fails; that DAG keeps its last good version | Fix the rows; sync again |
| Airflow down | Pipelines do not run; config still editable | Use the CLI sync fallback if needed |
| Two syncs at once | The second skips (Postgres advisory lock) | None needed |

## Adding a connector or a check type

A connector is one module in `dags/dag_factory/connectors/` that defines `SOURCE` and/or `SINK`; it is discovered automatically and works with every other connector. A check type is one `CheckSpec` in `quality/checks.py`. Both keep their rules in pure Python (validated at sync time without Airflow) and import Airflow providers only when a task is built. The `source_type` / `sink_type` values from the database can only select an existing module, so config data can never import arbitrary code. Guides: [connectors/README.md](../dags/dag_factory/connectors/README.md), [quality/README.md](../dags/dag_factory/quality/README.md).

## Security design

Airflow listens on an internal port only. nginx terminates TLS and is the only published port. See [SECURITY.md](SECURITY.md).
