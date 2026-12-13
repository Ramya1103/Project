"""Full pipeline on generated data: healthy days build baselines, a corrupted day must be caught."""
import json
import os

from sentinel.cli import main
from sentinel.storage.store import connect_store


def test_demo_detects_every_injected_defect(tmp_path, capsys):
    assert main(["demo", "--workdir", str(tmp_path / "d"), "--days", "8"]) == 0
    out = capsys.readouterr().out
    assert "INJECTED DEFECTS" in out

    store = connect_store(f"sqlite:///{tmp_path / 'd' / 'sentinel_metadata.db'}")
    runs = {r["dataset"]: r for r in store.latest_runs()}
    assert runs["customers"]["status"] == "healthy"
    assert runs["orders"]["status"] == "critical" and runs["payments"]["status"] == "critical"

    failed = {r["name"] for r in store.results_for_run(runs["orders"]["run_id"]) if r["status"] == "failed"}
    assert {"unique:order_id", "not_null:customer_id", "positive:order_amount", "referential:customer_id",
            "volume_anomaly", "freshness"} <= failed

    # exact counts match what the generator injected (no false positives on the clean columns)
    by_name = {r["name"]: r for r in store.results_for_run(runs["orders"]["run_id"])}
    assert by_name["referential:customer_id"]["failed_rows"] == 112
    assert by_name["positive:order_amount"]["failed_rows"] == 56
    assert by_name["unique:order_id"]["failed_rows"] == 220
    assert by_name["accepted_values:order_status"]["status"] == "passed"

    alerts = [json.loads(line) for line in (tmp_path / "d" / "reports" / "alerts.jsonl").read_text().splitlines()]
    assert {a["dataset"] for a in alerts} == {"orders", "payments"}
    assert "revenue_dashboard" in alerts[0]["body"]


def test_healthy_history_has_no_false_positives(tmp_path):
    from datetime import datetime, timedelta, timezone

    import yaml

    from sentinel.core.config import load_config
    from sentinel.core.engine import SentinelEngine
    from sentinel.datagen import generate, write_csvs
    from sentinel.demo import DATASETS, LINEAGE, RULES

    root = tmp_path
    (root / "config").mkdir()
    for n, d in (("datasets", DATASETS), ("rules", RULES), ("lineage", LINEAGE)):
        (root / "config" / f"{n}.yaml").write_text(yaml.safe_dump(d))
    store = connect_store("sqlite:///:memory:")
    base = datetime(2026, 11, 1, 6, tzinfo=timezone.utc)
    for i in range(15):
        day = base + timedelta(days=i)
        write_csvs(generate(day, n_orders=int(20_000 * (1 + (i % 5 - 2) * 0.015)), seed=i), root / "data")
        cfg = load_config(root / "config/datasets.yaml", root / "config/rules.yaml", root / "config/lineage.yaml")
        for rep in SentinelEngine(cfg, store).run_all(logical_date=day.date().isoformat(), now=day):
            assert not rep.failed, f"false positive on day {i}: {[(r.name, r.message) for r in rep.failed]}"


def test_schema_change_defect_is_caught(tmp_path):
    from datetime import datetime, timezone

    from sentinel.core.config import DatasetConfig, SentinelConfig
    from sentinel.core.engine import SentinelEngine
    from sentinel.datagen import generate

    now = datetime(2026, 12, 5, 6, tzinfo=timezone.utc)
    store = connect_store("sqlite:///:memory:")
    cfg = SentinelConfig(datasets={"orders": DatasetConfig(
        name="orders", schema={"required_columns": ["order_id", "customer_id"]})})
    good = generate(now, n_orders=500, defects=()).orders
    bad = generate(now, n_orders=500, defects=("schema_change",)).orders
    eng = SentinelEngine(cfg, store)
    assert eng.run_dataset("orders", "2026-12-04", df=good, now=now).status == "healthy"
    rep = eng.run_dataset("orders", "2026-12-05", df=bad, now=now)
    assert rep.status == "critical" and "customer_id" in rep.results[0].message


def test_cli_run_fail_on_critical_exit_code(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    import subprocess
    import sys
    subprocess.run([sys.executable, "-c", "from sentinel.datagen import *; from datetime import *; "
                    "write_csvs(generate(datetime.now(timezone.utc), n_orders=3000, defects=('duplicate_orders',)), 'sample_data')"], check=True)
    import shutil
    shutil.copytree(os.path.join(os.path.dirname(__file__), "..", "..", "config"), "config")
    code = main(["run", "--dataset", "orders", "--no-alert", "--fail-on-critical", "--store", "sqlite:///m.db"])
    assert code == 2
    assert (tmp_path / "reports" / "latest.html").exists()
