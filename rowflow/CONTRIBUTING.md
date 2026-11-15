# Contributing to Rowflow

Thanks for helping. Small fixes, new connectors, docs and bug reports are all welcome.

## Before you start

- Open an issue for larger changes so we can agree on the approach first.
- Never commit real secrets (`.env`, keys, certificates). `.gitignore` already excludes them.

## Development setup

Follow [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md) for a local stack. To run the tests without Docker:

```bash
python -m venv .venv && source .venv/bin/activate
pip install pytest                                    # validation tests only
pip install apache-airflow apache-airflow-providers-google fakeredis   # also runs the generator tests
pytest
```

Generator tests are skipped automatically when Airflow is not installed. SQL changes can be checked against a throwaway Postgres: load `sql/001_schema.sql`, `002_sample_data.sql`, `003_views.sql` in order.

## Adding a connector

Create `dags/dag_factory/connectors/<system>.py` defining `SOURCE` and/or `SINK`: see [connectors/README.md](dags/dag_factory/connectors/README.md#add-a-connector). Include a sample row and document every setting. New quality check types go in `dags/dag_factory/quality/checks.py`.

## Pull request checklist

- [ ] New connectors keep module-level imports free of Airflow and import providers inside `build()` functions
- [ ] `pytest` passes; `validation.py`, `connectors/` and `quality/` still import without Airflow installed
- [ ] SQL files still load in order on an empty database
- [ ] New settings, connectors or check types are documented
- [ ] No secrets, hostnames or personal data in the diff
- [ ] Describe how you tested it (and what you could not test)

A CI workflow is on the roadmap; contributions there are welcome.
