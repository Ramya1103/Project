"""Quality metadata store (SQLite locally, PostgreSQL in the compose stack).

Design notes
------------
* All writes are keyed upserts, so re-running a task for the same logical date
  replaces its rows instead of duplicating them (idempotent / retry-safe).
* SQL uses ``ON CONFLICT ... DO UPDATE`` which is identical in SQLite and PostgreSQL;
  only the placeholder style differs and is translated in one place.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from sentinel.core.models import DatasetReport

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS runs (
        run_id TEXT PRIMARY KEY, dataset TEXT NOT NULL, logical_date TEXT NOT NULL,
        started_at TEXT, finished_at TEXT, records BIGINT, duration_seconds DOUBLE PRECISION,
        quality_score DOUBLE PRECISION, status TEXT, checks_passed INTEGER, checks_failed INTEGER)""",
    """CREATE TABLE IF NOT EXISTS check_results (
        run_id TEXT NOT NULL, name TEXT NOT NULL, dataset TEXT NOT NULL, check_type TEXT,
        column_name TEXT, status TEXT, severity TEXT, dimension TEXT, observed TEXT, expected TEXT,
        message TEXT, failed_rows BIGINT, total_rows BIGINT, details TEXT, created_at TEXT,
        PRIMARY KEY (run_id, name))""",
    """CREATE TABLE IF NOT EXISTS metrics (
        dataset TEXT NOT NULL, logical_date TEXT NOT NULL, metric TEXT NOT NULL,
        value DOUBLE PRECISION, run_id TEXT, recorded_at TEXT,
        PRIMARY KEY (dataset, logical_date, metric))""",
    """CREATE TABLE IF NOT EXISTS schema_snapshots (
        dataset TEXT NOT NULL, captured_at TEXT NOT NULL, schema_json TEXT NOT NULL,
        pinned INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (dataset, captured_at))""",
    """CREATE TABLE IF NOT EXISTS profiles (
        dataset TEXT NOT NULL, column_name TEXT NOT NULL, logical_date TEXT NOT NULL,
        profile_json TEXT NOT NULL, PRIMARY KEY (dataset, column_name, logical_date))""",
    """CREATE TABLE IF NOT EXISTS alerts (
        alert_key TEXT PRIMARY KEY, dataset TEXT, severity TEXT, last_sent_at TEXT,
        send_count INTEGER DEFAULT 0, last_run_id TEXT)""",
    """CREATE TABLE IF NOT EXISTS pipeline_runs (
        dag_id TEXT NOT NULL, task_id TEXT NOT NULL, run_id TEXT NOT NULL, try_number INTEGER NOT NULL,
        state TEXT, start_time TEXT, end_time TEXT, duration_seconds DOUBLE PRECISION,
        records BIGINT, error TEXT, PRIMARY KEY (dag_id, task_id, run_id, try_number))""",
]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class MetadataStore:
    def __init__(self, conn: Any, paramstyle: str = "qmark") -> None:
        self._conn = conn
        self._style = paramstyle

    # -- plumbing ---------------------------------------------------------------------------
    def _q(self, sql: str) -> str:
        return sql.replace("?", "%s") if self._style == "format" else sql

    @contextmanager
    def _cursor(self) -> Iterator[Any]:
        cur = self._conn.cursor()
        try:
            yield cur
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        finally:
            cur.close()

    def execute(self, sql: str, params: tuple = ()) -> None:
        with self._cursor() as cur:
            cur.execute(self._q(sql), params)

    def query(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        cur = self._conn.cursor()
        try:
            cur.execute(self._q(sql), params)
            cols = [c[0] for c in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            self._conn.commit()
            return rows
        finally:
            cur.close()

    def init_schema(self) -> None:
        for ddl in SCHEMA:
            self.execute(ddl)

    def close(self) -> None:
        self._conn.close()

    # -- runs & results ---------------------------------------------------------------------
    def save_report(self, report: DatasetReport) -> None:
        """Atomic, idempotent persistence of a report (replaces any prior attempt for the run)."""
        with self._cursor() as cur:
            cur.execute(self._q("DELETE FROM check_results WHERE run_id = ?"), (report.run_id,))
            cur.execute(
                self._q(
                    """INSERT INTO runs (run_id, dataset, logical_date, started_at, finished_at, records,
                       duration_seconds, quality_score, status, checks_passed, checks_failed)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT (run_id) DO UPDATE SET started_at=excluded.started_at,
                       finished_at=excluded.finished_at, records=excluded.records,
                       duration_seconds=excluded.duration_seconds, quality_score=excluded.quality_score,
                       status=excluded.status, checks_passed=excluded.checks_passed,
                       checks_failed=excluded.checks_failed"""
                ),
                (report.run_id, report.dataset, report.logical_date, report.started_at.isoformat(),
                 report.finished_at.isoformat() if report.finished_at else None, report.records,
                 report.duration_seconds, report.quality_score, report.status,
                 len(report.passed), len(report.failed)),
            )
            for r in report.results:
                cur.execute(
                    self._q(
                        """INSERT INTO check_results (run_id, name, dataset, check_type, column_name, status,
                           severity, dimension, observed, expected, message, failed_rows, total_rows, details,
                           created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                           ON CONFLICT (run_id, name) DO UPDATE SET status=excluded.status,
                           severity=excluded.severity, observed=excluded.observed, message=excluded.message,
                           details=excluded.details"""
                    ),
                    (report.run_id, r.name, report.dataset, r.check_type, r.column, r.status.value,
                     r.severity.value, r.dimension, None if r.observed is None else str(r.observed),
                     r.expected, r.message, r.failed_rows, r.total_rows,
                     json.dumps(r.details, default=str), report.started_at.isoformat()),
                )

    def latest_runs(self) -> list[dict[str, Any]]:
        return self.query(
            """SELECT r.* FROM runs r JOIN (SELECT dataset, MAX(logical_date) AS ld FROM runs GROUP BY dataset) m
               ON r.dataset = m.dataset AND r.logical_date = m.ld ORDER BY r.dataset"""
        )

    def run_history(self, dataset: str, limit: int = 30) -> list[dict[str, Any]]:
        return self.query(
            "SELECT * FROM runs WHERE dataset = ? ORDER BY logical_date DESC LIMIT ?", (dataset, limit)
        )

    def results_for_run(self, run_id: str) -> list[dict[str, Any]]:
        return self.query("SELECT * FROM check_results WHERE run_id = ? ORDER BY name", (run_id,))

    # -- metrics (history used for baselines) -------------------------------------------------
    def record_metric(self, dataset: str, logical_date: str, metric: str, value: float, run_id: str | None = None) -> None:
        self.execute(
            """INSERT INTO metrics (dataset, logical_date, metric, value, run_id, recorded_at)
               VALUES (?,?,?,?,?,?) ON CONFLICT (dataset, logical_date, metric)
               DO UPDATE SET value=excluded.value, run_id=excluded.run_id, recorded_at=excluded.recorded_at""",
            (dataset, logical_date, metric, float(value), run_id, _utc_now().isoformat()),
        )

    def metric_history(self, dataset: str, metric: str, before: str | None = None, limit: int = 30) -> list[tuple[str, float]]:
        """Most-recent-first values strictly before ``before`` (so a retry never baselines against itself)."""
        if before:
            rows = self.query(
                "SELECT logical_date, value FROM metrics WHERE dataset=? AND metric=? AND logical_date < ? "
                "ORDER BY logical_date DESC LIMIT ?", (dataset, metric, before, limit))
        else:
            rows = self.query(
                "SELECT logical_date, value FROM metrics WHERE dataset=? AND metric=? "
                "ORDER BY logical_date DESC LIMIT ?", (dataset, metric, limit))
        return [(r["logical_date"], r["value"]) for r in rows]

    def latest_metric(self, dataset: str, metric: str) -> float | None:
        rows = self.query(
            "SELECT value FROM metrics WHERE dataset=? AND metric=? ORDER BY logical_date DESC LIMIT 1",
            (dataset, metric))
        return rows[0]["value"] if rows else None

    # -- schema snapshots --------------------------------------------------------------------
    def pinned_schema(self, dataset: str) -> dict[str, str] | None:
        rows = self.query(
            "SELECT schema_json FROM schema_snapshots WHERE dataset=? AND pinned=1 ORDER BY captured_at DESC LIMIT 1",
            (dataset,))
        return json.loads(rows[0]["schema_json"]) if rows else None

    def save_schema(self, dataset: str, schema: dict[str, str], pinned: bool = False) -> None:
        self.execute(
            "INSERT INTO schema_snapshots (dataset, captured_at, schema_json, pinned) VALUES (?,?,?,?)",
            (dataset, _utc_now().isoformat(timespec="microseconds"), json.dumps(schema, sort_keys=True), int(pinned)))

    def accept_latest_schema(self, dataset: str) -> bool:
        rows = self.query(
            "SELECT captured_at FROM schema_snapshots WHERE dataset=? ORDER BY captured_at DESC LIMIT 1", (dataset,))
        if not rows:
            return False
        self.execute("UPDATE schema_snapshots SET pinned=1 WHERE dataset=? AND captured_at=?",
                     (dataset, rows[0]["captured_at"]))
        return True

    # -- column profiles ----------------------------------------------------------------------
    def save_profile(self, dataset: str, column: str, logical_date: str, profile: dict[str, Any]) -> None:
        self.execute(
            """INSERT INTO profiles (dataset, column_name, logical_date, profile_json) VALUES (?,?,?,?)
               ON CONFLICT (dataset, column_name, logical_date) DO UPDATE SET profile_json=excluded.profile_json""",
            (dataset, column, logical_date, json.dumps(profile)))

    def previous_profile(self, dataset: str, column: str, before: str) -> dict[str, Any] | None:
        rows = self.query(
            "SELECT profile_json FROM profiles WHERE dataset=? AND column_name=? AND logical_date < ? "
            "ORDER BY logical_date DESC LIMIT 1", (dataset, column, before))
        return json.loads(rows[0]["profile_json"]) if rows else None

    # -- alert dedupe -------------------------------------------------------------------------
    def get_alert(self, key: str) -> dict[str, Any] | None:
        rows = self.query("SELECT * FROM alerts WHERE alert_key=?", (key,))
        return rows[0] if rows else None

    def mark_alert(self, key: str, dataset: str, severity: str, run_id: str, sent_at: datetime | None = None) -> None:
        self.execute(
            """INSERT INTO alerts (alert_key, dataset, severity, last_sent_at, send_count, last_run_id)
               VALUES (?,?,?,?,1,?) ON CONFLICT (alert_key) DO UPDATE SET last_sent_at=excluded.last_sent_at,
               send_count=alerts.send_count+1, last_run_id=excluded.last_run_id, severity=excluded.severity""",
            (key, dataset, severity, (sent_at or _utc_now()).isoformat(), run_id))

    # -- pipeline observability ---------------------------------------------------------------
    def record_pipeline_run(self, dag_id: str, task_id: str, run_id: str, try_number: int, state: str,
                            start_time: datetime | None, end_time: datetime | None,
                            records: int | None = None, error: str | None = None) -> None:
        duration = (end_time - start_time).total_seconds() if start_time and end_time else None
        self.execute(
            """INSERT INTO pipeline_runs (dag_id, task_id, run_id, try_number, state, start_time, end_time,
               duration_seconds, records, error) VALUES (?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT (dag_id, task_id, run_id, try_number) DO UPDATE SET state=excluded.state,
               end_time=excluded.end_time, duration_seconds=excluded.duration_seconds,
               records=excluded.records, error=excluded.error""",
            (dag_id, task_id, run_id, try_number, state,
             start_time.isoformat() if start_time else None, end_time.isoformat() if end_time else None,
             duration, records, error))

    def pipeline_runs(self, dag_id: str | None = None, limit: int = 500) -> list[dict[str, Any]]:
        if dag_id:
            return self.query("SELECT * FROM pipeline_runs WHERE dag_id=? ORDER BY start_time DESC LIMIT ?",
                              (dag_id, limit))
        return self.query("SELECT * FROM pipeline_runs ORDER BY start_time DESC LIMIT ?", (limit,))


def connect_store(url: str = "sqlite:///sentinel_metadata.db") -> MetadataStore:
    """``sqlite:///path`` or ``postgresql://user:pw@host:5432/db``."""
    if url.startswith("sqlite:///"):
        path = url[len("sqlite:///"):]
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path, check_same_thread=False)
        store = MetadataStore(conn, "qmark")
    elif url.startswith(("postgresql://", "postgres://")):
        import psycopg2  # lazy: only needed for the PostgreSQL backend

        store = MetadataStore(psycopg2.connect(url), "format")
    else:
        raise ValueError(f"unsupported metadata store url: {url}")
    store.init_schema()
    return store
