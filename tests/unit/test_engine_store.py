import pandas as pd

from sentinel.core.engine import make_run_id
from sentinel.core.lineage import downstream_impact, upstream_sources
from sentinel.core.models import CheckResult, Severity, Status, compute_quality_score


def test_run_id_is_deterministic():
    assert make_run_id("orders", "2026-12-05") == make_run_id("orders", "2026-12-05") != make_run_id("orders", "2026-12-06")


def test_quality_score_is_severity_weighted():
    def r(sev, ok): return CheckResult("d", "x", "n", Status.PASSED if ok else Status.FAILED, sev)
    assert compute_quality_score([]) == 100.0
    assert compute_quality_score([r(Severity.CRITICAL, True), r(Severity.WARNING, False)]) == round(100 * 5 / 7, 2)
    assert compute_quality_score([r(Severity.CRITICAL, False), r(Severity.WARNING, True)]) < 30


def test_rerun_same_logical_date_is_idempotent(make_engine, store, now):
    df = pd.DataFrame({"a": [1, 1]})
    eng = make_engine({"t": ({"validations": [{"type": "unique", "column": "a"}]}, df)})
    for _ in range(3):
        eng.run_dataset("t", "2026-12-05", now=now)
    assert store.query("SELECT COUNT(*) AS n FROM runs")[0]["n"] == 1
    assert store.query("SELECT COUNT(*) AS n FROM check_results")[0]["n"] == 1


def test_unreachable_source_is_a_critical_finding(store, now):
    from sentinel.core.config import DatasetConfig, SentinelConfig
    from sentinel.core.engine import SentinelEngine

    def boom(cfg): raise ConnectionError("warehouse down")
    cfg = SentinelConfig(datasets={"t": DatasetConfig(name="t", source="csv", path="x.csv")})
    rep = SentinelEngine(cfg, store, loader=boom).run_dataset("t", "2026-12-05", now=now)
    assert rep.status == "critical" and "warehouse down" in rep.results[0].message


def test_downstream_included_and_scorecard(make_engine, now):
    df = pd.DataFrame({"a": [1, 1]})
    eng = make_engine({"t": ({"validations": [{"type": "unique", "column": "a"}]}, df)}, lineage={"t": ["x"], "x": ["y"]})
    rep = eng.run_dataset("t", "2026-12-05", now=now)
    assert rep.downstream == ["x", "y"]
    assert rep.scorecard() == {"uniqueness": 0.0}


def test_lineage_bfs_cycle_safe():
    g = {"a": ["b"], "b": ["c", "a"], "c": []}
    assert downstream_impact(g, "a") == ["b", "c"]
    assert upstream_sources(g, "c") == ["b", "a"]


def test_store_persists_results_and_history(make_engine, store, now):
    df = pd.DataFrame({"a": [1, 2]})
    make_engine({"t": ({"validations": [{"type": "unique", "column": "a"}]}, df)}).run_dataset("t", "2026-12-05", now=now)
    run = store.latest_runs()[0]
    assert run["status"] == "healthy" and run["records"] == 2
    assert store.results_for_run(run["run_id"])[0]["check_type"] == "unique"
