"""Sentinel monitoring DAGs (Airflow 2.7+).

1. ``sentinel_monitoring``   - validates every configured dataset in parallel, runs dbt tests, ingests the
                               dbt results and writes a run summary. Alerts go out via AlertManager.
2. ``sentinel_quality_gate_example`` - the pattern for protecting a real pipeline: the downstream
                               publish step only runs if the data passes Sentinel's critical checks.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from sentinel.core.config import load_config
from sentinel.integrations.airflow.callbacks import on_failure, on_retry, on_success
from sentinel.integrations.airflow.operators import SentinelQualityOperator

CONFIG_DIR = os.getenv("SENTINEL_CONFIG_DIR", "/opt/sentinel/config")
DBT_DIR = os.getenv("SENTINEL_DBT_DIR", "/opt/sentinel/dbt")
PATHS = dict(datasets_path=f"{CONFIG_DIR}/datasets.yaml", rules_path=f"{CONFIG_DIR}/rules.yaml",
             lineage_path=f"{CONFIG_DIR}/lineage.yaml")

default_args = {
    "owner": "data-platform",
    "retries": 2,                                   # safe: Sentinel runs are idempotent per (dataset, ds)
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=20),
    "sla": timedelta(minutes=30),                   # Airflow SLA miss => visible in the UI / callbacks
    "on_success_callback": on_success,
    "on_failure_callback": on_failure,
    "on_retry_callback": on_retry,
}


def _ingest_dbt(ds: str, **_) -> None:
    from pathlib import Path

    from sentinel.integrations.dbt.results_parser import ingest_into_store, parse_run_results
    from sentinel.storage.store import connect_store

    rr = Path(DBT_DIR) / "target" / "run_results.json"
    if not rr.exists():
        raise FileNotFoundError(f"{rr} not found - did dbt test run?")
    store = connect_store(os.getenv("SENTINEL_METADATA_URL", "sqlite:///sentinel_metadata.db"))
    try:
        ingest_into_store(store, parse_run_results(rr, Path(DBT_DIR) / "target" / "manifest.json"), ds)
    finally:
        store.close()


def _summary(ds: str, **_) -> None:
    from sentinel.observability.pipeline_monitor import silent_failures
    from sentinel.storage.store import connect_store

    store = connect_store(os.getenv("SENTINEL_METADATA_URL", "sqlite:///sentinel_metadata.db"))
    try:
        for r in store.latest_runs():
            print(f"{r['dataset']:28} {r['status']:9} score={r['quality_score']}")
        for s in silent_failures(store):
            print(f"SILENT FAILURE: {s['dag_id']}.{s['task_id']} succeeded but data for {s['logical_date']} is critical")
    finally:
        store.close()


with DAG(
    dag_id="sentinel_monitoring",
    description="Validate datasets, run dbt tests and publish data-health metrics",
    start_date=datetime(2026, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["sentinel", "data-quality"],
) as monitoring:
    start = EmptyOperator(task_id="start")
    config = load_config(**{"datasets_path": PATHS["datasets_path"], "rules_path": None, "lineage_path": None}) \
        if os.path.exists(PATHS["datasets_path"]) else None
    checks = [
        SentinelQualityOperator(task_id=name, dataset=name, fail_on_critical=False, **PATHS)
        for name in (config.datasets if config else [])
    ]
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir . || true",   # failures are ingested, not fatal here
        trigger_rule="all_done",
    )
    ingest = PythonOperator(task_id="ingest_dbt_results", python_callable=_ingest_dbt, trigger_rule="all_done")
    summary = PythonOperator(task_id="publish_summary", python_callable=_summary, trigger_rule="all_done")

    start >> checks >> dbt_test >> ingest >> summary if checks else start >> dbt_test >> ingest >> summary


with DAG(
    dag_id="sentinel_quality_gate_example",
    description="Pattern: block downstream publication when critical data-quality checks fail",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={**default_args, "retries": 1},
    tags=["sentinel", "example"],
) as gate:
    load = EmptyOperator(task_id="load_orders")                      # stand-in for the real ingestion task
    gate_orders = SentinelQualityOperator(task_id="orders", dataset="orders", fail_on_critical=True, **PATHS)
    publish = EmptyOperator(task_id="publish_revenue_dashboard")     # only runs when the gate passes
    load >> gate_orders >> publish
