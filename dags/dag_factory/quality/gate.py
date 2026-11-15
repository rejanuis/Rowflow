"""Runs a list of checks and turns the outcome into a pass / fail decision. Pure Python except run_quality_gate."""
from __future__ import annotations

import logging
from datetime import date, datetime
from decimal import Decimal

from .checks import CHECKS

log = logging.getLogger(__name__)


def describe(target: dict) -> str:
    if target["type"] in ("gcs", "s3"):
        scheme = "gs" if target["type"] == "gcs" else "s3"
        return f"{scheme}://{target['bucket']}/{','.join(target['patterns'])}"
    return f"{target['type']}:{target.get('table') or '(query)'}"


def _jsonable(value):
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value if value is None or isinstance(value, (bool, int, float, str)) else str(value)


def run_checks(checks: list[dict], runner_for) -> list[dict]:
    """Evaluate every check (one failing check never stops the others). runner_for(target) -> runner."""
    results = []
    for check in checks:
        spec = CHECKS[check["check_type"]]
        status, observed, message = "passed", None, ""
        try:
            outcome = spec.run(check["params"], check["target"], runner_for(check["target"]))
            status, observed, message = ("passed" if outcome.ok else "failed"), outcome.observed, outcome.message
        except Exception as exc:                                   # connectivity, permissions, bad SQL ...
            status, message = "error", f"{type(exc).__name__}: {exc}"
        results.append({"check_id": check["check_id"], "check_type": check["check_type"], "scope": check.get("scope"),
                        "target": describe(check["target"]), "status": status, "observed": _jsonable(observed),
                        "message": message, "on_fail": check.get("on_fail", "fail")})
    return results


def blocking(results: list[dict], status: str) -> list[dict]:
    return [r for r in results if r["status"] == status and r["on_fail"] == "fail"]


def report(label: str, results: list[dict]) -> str:
    icon = {"passed": "PASS", "failed": "FAIL", "error": "ERR "}
    lines = [f"Quality report: {label}"]
    for r in results:
        warn = " (warn only)" if r["status"] != "passed" and r["on_fail"] == "warn" else ""
        lines.append(f"  [{icon[r['status']]}] {r['check_id']} {r['check_type']} on {r['target']}: {r['message']}{warn}")
    lines.append(f"  {sum(r['status'] == 'passed' for r in results)}/{len(results)} passed")
    return "\n".join(lines)


def run_quality_gate(*, label: str, checks: list[dict]) -> list[dict]:
    """Airflow task body. Fails the task, and with it its task group / DAG, when a blocking check fails."""
    from airflow.exceptions import AirflowException, AirflowFailException

    from .runners import get_runner
    results = run_checks(checks, get_runner)
    text = report(label, results)
    log.info("\n%s", text)
    if blocking(results, "failed"):
        raise AirflowFailException(text)                           # bad data: retrying will not help
    if blocking(results, "error"):
        raise AirflowException(text)                               # could not evaluate: a retry may
    return results
