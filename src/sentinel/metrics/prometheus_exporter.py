"""Prometheus exposition built straight from the metadata store (no client library required).

Run as a tiny HTTP server (``sentinel serve-metrics``) or write a textfile for node_exporter.
"""
from __future__ import annotations

from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

from sentinel.observability.pipeline_monitor import pipeline_summary, silent_failures


def _esc(v: str) -> str:
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


def _line(name: str, labels: dict[str, str], value: float) -> str:
    lab = ",".join(f'{k}="{_esc(v)}"' for k, v in labels.items())
    value = float(value)
    return f"{name}{{{lab}}} {value}" if lab else f"{name} {value}"


def _epoch(iso: str | None) -> float:
    """Unix seconds from an ISO timestamp; naive values are treated as UTC."""
    try:
        dt = datetime.fromisoformat(iso)
    except (TypeError, ValueError):
        return 0.0
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()


def render_metrics(store) -> str:
    out: list[str] = []

    def head(name: str, help_: str, typ: str = "gauge") -> None:
        out.append(f"# HELP {name} {help_}")
        out.append(f"# TYPE {name} {typ}")

    runs = store.latest_runs()
    head("sentinel_dataset_quality_score", "Severity-weighted quality score (0-100) of the latest run")
    for r in runs:
        out.append(_line("sentinel_dataset_quality_score", {"dataset": r["dataset"]}, r["quality_score"] or 0))
    head("sentinel_dataset_records", "Records processed in the latest run")
    for r in runs:
        out.append(_line("sentinel_dataset_records", {"dataset": r["dataset"]}, r["records"] or 0))
    head("sentinel_dataset_healthy", "1 when the latest run has no failed checks, else 0")
    for r in runs:
        out.append(_line("sentinel_dataset_healthy", {"dataset": r["dataset"]}, 1 if r["status"] == "healthy" else 0))
    head("sentinel_run_duration_seconds", "Validation duration of the latest run")
    for r in runs:
        out.append(_line("sentinel_run_duration_seconds", {"dataset": r["dataset"]}, r["duration_seconds"] or 0))
    head("sentinel_dataset_last_run_timestamp_seconds", "Unix time of the latest validation run")
    for r in runs:
        out.append(_line("sentinel_dataset_last_run_timestamp_seconds", {"dataset": r["dataset"]}, _epoch(r["started_at"])))

    head("sentinel_checks", "Check outcomes in the latest run by status and severity")
    head("sentinel_dataset_freshness_lag_minutes", "Age of the newest record at latest run")
    for r in runs:
        counts: dict[tuple[str, str], int] = {}
        for c in store.results_for_run(r["run_id"]):
            k = ("passed" if c["status"] == "passed" else "failed", c["severity"])
            counts[k] = counts.get(k, 0) + 1
        for (status, sev), n in sorted(counts.items()):
            out.append(_line("sentinel_checks", {"dataset": r["dataset"], "status": status, "severity": sev}, n))
    for r in runs:
        lag = store.latest_metric(r["dataset"], "freshness_lag_minutes")
        if lag is not None:
            out.append(_line("sentinel_dataset_freshness_lag_minutes", {"dataset": r["dataset"]}, round(lag, 2)))

    summary = pipeline_summary(store)
    head("sentinel_pipeline_failure_ratio", "Share of task attempts that failed per DAG")
    for dag, s in summary.items():
        out.append(_line("sentinel_pipeline_failure_ratio", {"dag": dag}, s["failure_ratio"]))
    head("sentinel_pipeline_duration_p95_seconds", "95th percentile task duration per DAG")
    for dag, s in summary.items():
        out.append(_line("sentinel_pipeline_duration_p95_seconds", {"dag": dag}, s["p95_duration_seconds"]))
    head("sentinel_pipeline_retries", "Task attempts beyond the first per DAG")
    for dag, s in summary.items():
        out.append(_line("sentinel_pipeline_retries", {"dag": dag}, s["retries"]))
    head("sentinel_silent_failures", "DAG runs that succeeded while the data quality run was critical")
    sf = silent_failures(store)
    by_dag: dict[str, int] = {d: 0 for d in summary}
    for item in sf:
        by_dag[item["dag_id"]] = by_dag.get(item["dag_id"], 0) + 1
    for dag, n in by_dag.items():
        out.append(_line("sentinel_silent_failures", {"dag": dag}, n))
    return "\n".join(out) + "\n"


def serve(store_factory, port: int = 9108) -> None:
    """Blocking HTTP server exposing /metrics. ``store_factory`` yields a fresh store per scrape."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            if self.path not in ("/metrics", "/"):
                self.send_error(404)
                return
            store = store_factory()
            try:
                body = render_metrics(store).encode()
            finally:
                store.close()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):  # keep stdout quiet
            pass

    HTTPServer(("0.0.0.0", port), Handler).serve_forever()  # noqa: S104 (container-internal)


def write_textfile(store, path: str) -> None:
    with open(path, "w") as fh:
        fh.write(render_metrics(store))
