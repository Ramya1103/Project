"""Ingest dbt test results (target/run_results.json) as Sentinel check results."""
from __future__ import annotations

import json
import re
from pathlib import Path

from sentinel.core.engine import make_run_id
from sentinel.core.models import CheckResult, DatasetReport, Severity, Status, utcnow

_STATUS = {"pass": Status.PASSED, "success": Status.PASSED, "fail": Status.FAILED, "error": Status.ERROR,
           "warn": Status.FAILED, "skipped": Status.SKIPPED}


_TEST_PREFIX = re.compile(r"^(not_null|unique|accepted_values|relationships|dbt_expectations_[a-z_]+?|[a-z]+)_")


def _model_from_unique_id(unique_id: str, depends: list[str] | None = None) -> str:
    """Model a dbt test belongs to.

    Exact when the manifest is supplied (``depends_on.nodes``). Without a manifest a test's unique_id
    does not separate model from column, so we fall back to ``<model>_<column>`` text (hash removed);
    pass ``--manifest target/manifest.json`` in production.
    """
    if depends:
        return depends[0].split(".")[-1]
    name = unique_id.split(".")[2]
    return _TEST_PREFIX.sub("", name, count=1)


def parse_run_results(path: str | Path, manifest_path: str | Path | None = None) -> list[CheckResult]:
    doc = json.loads(Path(path).read_text())
    deps: dict[str, list[str]] = {}
    if manifest_path and Path(manifest_path).exists():
        nodes = json.loads(Path(manifest_path).read_text()).get("nodes", {})
        deps = {k: v.get("depends_on", {}).get("nodes", []) for k, v in nodes.items()}
    out: list[CheckResult] = []
    for r in doc.get("results", []):
        uid = r["unique_id"]
        if not uid.startswith("test."):
            continue
        status = _STATUS.get(str(r.get("status")).lower(), Status.ERROR)
        model = _model_from_unique_id(uid, [d for d in deps.get(uid, []) if d.startswith("model.")])
        warn = str(r.get("status")).lower() == "warn"
        out.append(CheckResult(
            dataset=model, check_type="dbt_test", name=f"dbt:{uid.split('.')[2]}", status=status,
            severity=Severity.WARNING if warn else Severity.CRITICAL,
            message=r.get("message") or f"dbt test {r.get('status')}", dimension="consistency",
            failed_rows=r.get("failures"), observed=r.get("failures"), expected="0 failing rows",
            details={"execution_time": r.get("execution_time"), "unique_id": uid}))
    return out


def ingest_into_store(store, results: list[CheckResult], logical_date: str, namespace: str = "dbt") -> list[DatasetReport]:
    """Group dbt results by model and persist as reports under ``<model>`` with a ``dbt`` namespace run id."""
    by_model: dict[str, list[CheckResult]] = {}
    for r in results:
        by_model.setdefault(r.dataset, []).append(r)
    reports = []
    for model, items in by_model.items():
        now = utcnow()
        rep = DatasetReport(run_id=make_run_id(f"{namespace}:{model}", logical_date), dataset=f"{namespace}:{model}",
                            logical_date=logical_date, started_at=now, finished_at=now, results=items)
        store.save_report(rep)
        reports.append(rep)
    return reports
