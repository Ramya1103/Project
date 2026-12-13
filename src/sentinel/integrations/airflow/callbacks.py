"""Airflow callbacks that feed task-level health into Sentinel (pure Python, unit-testable).

Wire them with ``default_args={"on_success_callback": ..., "on_failure_callback": ..., "on_retry_callback": ...}``.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any, Callable

from sentinel.storage.store import connect_store


def _store():
    return connect_store(os.getenv("SENTINEL_METADATA_URL", "sqlite:///sentinel_metadata.db"))


def _record(context: dict[str, Any], state: str, store_factory: Callable = _store) -> None:
    ti = context["task_instance"]
    start = getattr(ti, "start_date", None)
    end = getattr(ti, "end_date", None) or datetime.now(timezone.utc)
    exc = context.get("exception")
    store = store_factory()
    try:
        store.record_pipeline_run(
            dag_id=ti.dag_id, task_id=ti.task_id, run_id=context["run_id"], try_number=int(ti.try_number),
            state=state, start_time=start, end_time=end, records=getattr(ti, "xcom_records", None),
            error=str(exc)[:500] if exc else None)
    finally:
        store.close()


def on_success(context: dict[str, Any]) -> None:
    _record(context, "success")


def on_failure(context: dict[str, Any]) -> None:
    _record(context, "failed")


def on_retry(context: dict[str, Any]) -> None:
    _record(context, "retry")
