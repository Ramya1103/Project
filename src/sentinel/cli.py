"""``sentinel`` command line interface."""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from sentinel.alerting.alert_manager import AlertManager
from sentinel.core.config import load_config
from sentinel.core.engine import SentinelEngine
from sentinel.core.registry import available_checks
from sentinel.reporting.report import console_summary, write_html, write_json
from sentinel.storage.store import connect_store

DEFAULT_STORE = os.getenv("SENTINEL_METADATA_URL", "sqlite:///sentinel_metadata.db")


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--config", default="config/datasets.yaml")
    p.add_argument("--rules", default="config/rules.yaml")
    p.add_argument("--lineage", default="config/lineage.yaml")
    p.add_argument("--store", default=DEFAULT_STORE, help="sqlite:///file.db or postgresql://...")


def cmd_run(a) -> int:
    cfg = load_config(a.config, a.rules, a.lineage)
    store = connect_store(a.store)
    engine = SentinelEngine(cfg, store)
    reports = engine.run_all(logical_date=a.date, only=a.dataset or None)
    alerts = AlertManager.from_config(cfg.alerting, store) if not a.no_alert else None
    for r in reports:
        print(console_summary(r))
        if alerts:
            alerts.process(r)
    write_json(reports, Path(a.report_dir) / "latest.json")
    write_html(reports, Path(a.report_dir) / "latest.html")
    print(f"\nreports written to {a.report_dir}/latest.json and latest.html")
    if a.fail_on_critical and any(r.critical_failures for r in reports):
        return 2
    return 0


def cmd_status(a) -> int:
    store = connect_store(a.store)
    print(f"{'dataset':24}{'logical_date':14}{'status':10}{'score':>7}{'records':>10}{'failed':>8}")
    for r in store.latest_runs():
        print(f"{r['dataset']:24}{r['logical_date']:14}{r['status']:10}{r['quality_score']:>7.1f}{r['records']:>10}{r['checks_failed']:>8}")
    return 0


def cmd_serve(a) -> int:
    from sentinel.metrics.prometheus_exporter import serve

    print(f"serving Prometheus metrics on :{a.port}/metrics")
    serve(lambda: connect_store(a.store), a.port)
    return 0


def cmd_schema_accept(a) -> int:
    store = connect_store(a.store)
    ok = store.accept_latest_schema(a.dataset)
    print("latest schema pinned as the new baseline" if ok else "no schema snapshot found")
    return 0 if ok else 1


def cmd_ingest_dbt(a) -> int:
    from sentinel.integrations.dbt.results_parser import ingest_into_store, parse_run_results

    results = parse_run_results(a.run_results, a.manifest)
    reps = ingest_into_store(connect_store(a.store), results, a.date or datetime.now(timezone.utc).date().isoformat())
    for r in reps:
        print(console_summary(r))
    return 0


def cmd_demo(a) -> int:
    from sentinel.demo import run_demo

    return run_demo(a.workdir, a.days, a.html)


def cmd_checks(_a) -> int:
    import sentinel.validation  # noqa: F401

    print("\n".join(available_checks()))
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=os.getenv("SENTINEL_LOG_LEVEL", "WARNING"),
                        format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}')
    ap = argparse.ArgumentParser(prog="sentinel", description="Sentinel - data quality & observability")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("run", help="validate datasets")
    _add_common(p)
    p.add_argument("--dataset", action="append", help="limit to a dataset (repeatable)")
    p.add_argument("--date", help="logical date YYYY-MM-DD (default: today UTC)")
    p.add_argument("--report-dir", default="reports")
    p.add_argument("--no-alert", action="store_true")
    p.add_argument("--fail-on-critical", action="store_true", help="exit 2 if any critical check fails")
    p.set_defaults(fn=cmd_run)

    p = sub.add_parser("status", help="latest status of every dataset")
    p.add_argument("--store", default=DEFAULT_STORE)
    p.set_defaults(fn=cmd_status)

    p = sub.add_parser("serve-metrics", help="expose Prometheus metrics")
    p.add_argument("--store", default=DEFAULT_STORE)
    p.add_argument("--port", type=int, default=9108)
    p.set_defaults(fn=cmd_serve)

    p = sub.add_parser("schema-accept", help="accept the latest observed schema as the new baseline")
    p.add_argument("dataset")
    p.add_argument("--store", default=DEFAULT_STORE)
    p.set_defaults(fn=cmd_schema_accept)

    p = sub.add_parser("ingest-dbt", help="load dbt run_results.json")
    p.add_argument("run_results")
    p.add_argument("--manifest")
    p.add_argument("--date")
    p.add_argument("--store", default=DEFAULT_STORE)
    p.set_defaults(fn=cmd_ingest_dbt)

    p = sub.add_parser("demo", help="simulate N healthy days then a bad day; shows detection end to end")
    p.add_argument("--workdir", default="demo_run")
    p.add_argument("--days", type=int, default=10)
    p.add_argument("--html", action="store_true")
    p.set_defaults(fn=cmd_demo)

    p = sub.add_parser("list-checks", help="list registered validation types")
    p.set_defaults(fn=cmd_checks)

    args = ap.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
