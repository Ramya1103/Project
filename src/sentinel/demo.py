"""End-to-end demo: N healthy days build baselines, then a corrupted day shows what Sentinel catches."""
from __future__ import annotations

import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from sentinel.alerting.alert_manager import AlertManager
from sentinel.core.config import load_config
from sentinel.core.engine import SentinelEngine
from sentinel.datagen import generate, write_csvs
from sentinel.reporting.report import console_summary, write_html, write_json
from sentinel.storage.store import connect_store

DATASETS = {"datasets": [
    {"name": "customers", "source": "csv", "path": "data/customers.csv", "owner": "crm-team",
     "schema": {"required_columns": ["customer_id", "email", "state"]},
     "validations": [{"type": "unique", "column": "customer_id"}, {"type": "not_null", "column": "email"},
                     {"type": "regex", "column": "email", "pattern": r"[^@\s]+@[^@\s]+\.[a-z]+"}]},
    {"name": "orders", "source": "csv", "path": "data/orders.csv", "owner": "commerce-team",
     "freshness": {"timestamp_column": "updated_at", "maximum_delay_minutes": 30},
     "schema": {"required_columns": ["order_id", "customer_id", "order_amount", "order_timestamp"],
                "columns": {"order_id": "integer", "customer_id": "float", "order_amount": "float"}},
     "validations": [
         {"type": "not_null", "column": "order_id"}, {"type": "unique", "column": "order_id"},
         {"type": "not_null", "column": "customer_id"}, {"type": "positive", "column": "order_amount"},
         {"type": "referential", "column": "customer_id", "reference_dataset": "customers", "reference_column": "customer_id"},
         {"type": "accepted_values", "column": "order_status", "values": ["delivered", "shipped", "processing", "canceled"]},
         {"type": "volume_anomaly", "minimum_records": 1000, "maximum_deviation_percent": 40},
         {"type": "metric_anomaly", "column": "order_amount", "metric": "mean", "max_zscore": 4},
         {"type": "distribution_drift", "column": "order_amount", "max_psi": 0.25}]},
    {"name": "payments", "source": "csv", "path": "data/payments.csv", "owner": "payments-team",
     "freshness": {"timestamp_column": "created_at", "maximum_delay_minutes": 30},
     "validations": [
         {"type": "unique", "column": "payment_id"}, {"type": "positive", "column": "payment_value"},
         {"type": "referential", "column": "order_id", "reference_dataset": "orders", "reference_column": "order_id"},
         {"type": "accepted_values", "column": "payment_type", "values": ["credit_card", "boleto", "voucher", "debit_card"]},
         {"type": "volume_anomaly", "minimum_records": 1000, "maximum_deviation_percent": 40}]},
]}
RULES = {"defaults": {"severity": {}}, "alerting": {"cooldown_minutes": 60, "min_severity": "warning",
         "file": {"enabled": True, "path": "reports/alerts.jsonl"},
         "routing": {"critical": ["console", "file"], "warning": ["file"], "info": []}}}
LINEAGE = {"edges": [
    {"upstream": "customers", "downstream": "orders"}, {"upstream": "orders", "downstream": "fct_revenue"},
    {"upstream": "payments", "downstream": "fct_revenue"}, {"upstream": "fct_revenue", "downstream": "revenue_dashboard"}]}

BAD_DAY = ("duplicate_orders", "null_customers", "negative_amounts", "orphan_customers", "volume_drop",
           "stale_data", "invalid_payment_type")


def run_demo(workdir: str = "demo_run", days: int = 10, html: bool = False) -> int:
    root = Path(workdir)
    if root.exists():
        shutil.rmtree(root)
    (root / "config").mkdir(parents=True)
    (root / "config/datasets.yaml").write_text(yaml.safe_dump(DATASETS, sort_keys=False))
    (root / "config/rules.yaml").write_text(yaml.safe_dump(RULES, sort_keys=False))
    (root / "config/lineage.yaml").write_text(yaml.safe_dump(LINEAGE, sort_keys=False))
    store = connect_store(f"sqlite:///{root}/sentinel_metadata.db")

    base = datetime.now(timezone.utc).replace(hour=6, minute=0, second=0, microsecond=0) - timedelta(days=days)
    print(f"Simulating {days} healthy days to build baselines...")
    for i in range(days):
        day = base + timedelta(days=i)
        n = int(20_000 * (1 + (i % 5 - 2) * 0.015))       # normal +-3% wobble
        write_csvs(generate(day, n_orders=n, seed=100 + i), root / "data")
        cfg = load_config(root / "config/datasets.yaml", root / "config/rules.yaml", root / "config/lineage.yaml")
        reps = SentinelEngine(cfg, store).run_all(logical_date=day.date().isoformat(), now=day)
        print(f"  {day.date()}  " + "  ".join(f"{r.dataset}={r.quality_score:.0f}" for r in reps))

    bad_day = base + timedelta(days=days)
    frames = generate(bad_day, seed=999, defects=BAD_DAY)
    write_csvs(frames, root / "data")
    print(f"\nINJECTED DEFECTS on {bad_day.date()}: {frames.injected}\n")
    cfg = load_config(root / "config/datasets.yaml", root / "config/rules.yaml", root / "config/lineage.yaml")
    import os
    cwd = os.getcwd()
    os.chdir(root)  # alerts.jsonl path is relative to the demo folder
    try:
        reports = SentinelEngine(cfg, store).run_all(logical_date=bad_day.date().isoformat(), now=bad_day)
        mgr = AlertManager.from_config(cfg.alerting, store)
        for r in reports:
            print(console_summary(r))
            mgr.process(r)
        write_json(reports, "reports/latest.json")
        if html:
            write_html(reports, "reports/latest.html")
    finally:
        os.chdir(cwd)
    print(f"\nArtifacts in {root}/ (metadata DB, reports/, alerts.jsonl)")
    return 0
