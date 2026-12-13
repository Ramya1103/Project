"""Pipeline (DAG/task) observability and the "green DAG, bad data" cross-check."""
from __future__ import annotations

import numpy as np


def pipeline_summary(store, dag_id: str | None = None) -> dict[str, dict]:
    rows = store.pipeline_runs(dag_id, limit=2000)
    by_dag: dict[str, list[dict]] = {}
    for r in rows:
        by_dag.setdefault(r["dag_id"], []).append(r)
    out: dict[str, dict] = {}
    for dag, items in by_dag.items():
        durations = [i["duration_seconds"] for i in items if i["duration_seconds"] is not None]
        failures = sum(1 for i in items if i["state"] == "failed")
        out[dag] = {
            "attempts": len(items),
            "failures": failures,
            "failure_ratio": round(failures / len(items), 4) if items else 0.0,
            "retries": sum(1 for i in items if i["try_number"] > 1),
            "avg_duration_seconds": round(float(np.mean(durations)), 2) if durations else 0.0,
            "p95_duration_seconds": round(float(np.percentile(durations, 95)), 2) if durations else 0.0,
            "records": sum(i["records"] or 0 for i in items),
        }
    return out


def silent_failures(store) -> list[dict]:
    """DAG task runs reported as *success* whose data-quality run was critical.

    This is Sentinel's headline value: orchestrator health != data health.
    A pipeline run matches a quality run when the task_id equals the dataset name and the
    logical date appears in the pipeline run id (Airflow: ``scheduled__2026-12-05T00:00:00+00:00``).
    Matching happens in Python so the SQL stays portable between SQLite and PostgreSQL.
    """
    critical = store.query("SELECT dataset, logical_date, quality_score FROM runs WHERE status = 'critical'")
    if not critical:
        return []
    ok_tasks = store.query("SELECT dag_id, task_id, run_id FROM pipeline_runs WHERE state = 'success'")
    found, seen = [], set()
    for r in critical:
        for p in ok_tasks:
            if p["task_id"] == r["dataset"] and r["logical_date"] in p["run_id"]:
                key = (p["dag_id"], p["task_id"], p["run_id"])
                if key not in seen:
                    seen.add(key)
                    found.append({"dag_id": p["dag_id"], "task_id": p["task_id"], "dag_run_id": p["run_id"],
                                  "dataset": r["dataset"], "logical_date": r["logical_date"],
                                  "quality_score": r["quality_score"]})
    return found
