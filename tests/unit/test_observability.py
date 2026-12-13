import math

import numpy as np
import pandas as pd

from sentinel.core.models import Status
from sentinel.observability.anomaly_detector import psi, robust_zscore


def test_robust_zscore_ignores_outlier_in_history():
    hist = [100, 101, 99, 100, 102, 98, 100, 10_000]   # one wild day
    assert abs(robust_zscore(100, hist)) < 1           # mean/std baselines would be wrecked by it
    assert robust_zscore(500, hist) > 10


def test_robust_zscore_flat_history():
    assert robust_zscore(5, [5, 5, 5, 5]) == 0.0
    assert math.isinf(robust_zscore(6, [5, 5, 5, 5]))
    assert robust_zscore(5, [5, 5]) is None


def test_psi_identical_is_zero_and_shifted_is_large():
    assert psi([.25] * 4, [.25] * 4) == 0
    assert psi([.25] * 4, [.7, .1, .1, .1]) > 0.25


def seed_counts(store, counts, dataset="t"):
    for i, c in enumerate(counts):
        store.record_metric(dataset, f"2026-11-{i+1:02d}", "row_count", c)


def test_volume_warmup_then_detects_drop(make_engine, store, now):
    cfg = {"validations": [{"type": "volume_anomaly", "minimum_records": 10, "maximum_deviation_percent": 40}]}
    df = lambda n: pd.DataFrame({"a": range(n)})
    r = make_engine({"t": (cfg, df(100))}).run_dataset("t", "2026-12-05", now=now).results[0]
    assert r.passed and r.details["warming_up"]

    seed_counts(store, [100, 102, 98, 101, 99, 100])
    ok = make_engine({"t": (cfg, df(95))}).run_dataset("t", "2026-12-05", now=now).results[0]
    assert ok.passed
    drop = make_engine({"t": (cfg, df(55))}).run_dataset("t", "2026-12-05", now=now).results[0]
    assert drop.status == Status.FAILED and "-45" in drop.message


def test_volume_minimum_floor_even_without_history(make_engine, now):
    cfg = {"validations": [{"type": "volume_anomaly", "minimum_records": 1000}]}
    r = make_engine({"t": (cfg, pd.DataFrame({"a": range(5)}))}).run_dataset("t", "2026-12-05", now=now).results[0]
    assert r.status == Status.FAILED and "below the minimum" in r.message


def test_volume_spike_also_detected(make_engine, store, now):
    cfg = {"validations": [{"type": "volume_anomaly", "maximum_deviation_percent": 40}]}
    seed_counts(store, [100] * 6)
    r = make_engine({"t": (cfg, pd.DataFrame({"a": range(300)}))}).run_dataset("t", "2026-12-05", now=now).results[0]
    assert r.status == Status.FAILED and "+200" in r.message


def test_volume_baseline_excludes_current_date_so_retries_are_stable(make_engine, store, now):
    cfg = {"validations": [{"type": "volume_anomaly", "maximum_deviation_percent": 40}]}
    seed_counts(store, [100] * 6)
    eng = make_engine({"t": (cfg, pd.DataFrame({"a": range(55)}))})
    first = eng.run_dataset("t", "2026-12-05", now=now).results[0]
    second = eng.run_dataset("t", "2026-12-05", now=now).results[0]   # Airflow retry
    assert first.status == second.status == Status.FAILED
    assert first.details["baseline_median"] == second.details["baseline_median"] == 100


def test_weekday_seasonality_uses_same_weekday(make_engine, store, now):
    # Mondays ~1000, other days ~100. A Monday of 1000 must pass.
    import datetime as dt
    d = dt.date(2026, 10, 5)  # a Monday
    for i in range(40):
        day = d + dt.timedelta(days=i)
        store.record_metric("t", day.isoformat(), "row_count", 1000 if day.weekday() == 0 else 100)
    cfg = {"validations": [{"type": "volume_anomaly", "maximum_deviation_percent": 40, "seasonality": "weekday"}]}
    monday = "2026-11-16"
    assert dt.date.fromisoformat(monday).weekday() == 0
    r = make_engine({"t": (cfg, pd.DataFrame({"a": range(1000)}))}).run_dataset("t", monday, now=now).results[0]
    assert r.passed and r.details["baseline_basis"] == "same weekday"


def test_metric_anomaly_flags_mean_shift(make_engine, store, now):
    cfg = {"validations": [{"type": "metric_anomaly", "column": "x", "metric": "mean", "max_zscore": 4}]}
    rng = np.random.default_rng(0)
    for i in range(8):
        make_engine({"t": (cfg, pd.DataFrame({"x": rng.normal(100, 5, 500)}))}).run_dataset("t", f"2026-11-{i+1:02d}", now=now)
    r = make_engine({"t": (cfg, pd.DataFrame({"x": rng.normal(100, 5, 500) * 2}))}).run_dataset("t", "2026-11-20", now=now).results[0]
    assert r.status == Status.FAILED


def test_distribution_drift_psi(make_engine, now):
    cfg = {"validations": [{"type": "distribution_drift", "column": "x", "max_psi": 0.25}]}
    rng = np.random.default_rng(1)
    make_engine({"t": (cfg, pd.DataFrame({"x": rng.normal(0, 1, 5000)}))}).run_dataset("t", "2026-11-01", now=now)
    same = make_engine({"t": (cfg, pd.DataFrame({"x": rng.normal(0, 1, 5000)}))}).run_dataset("t", "2026-11-02", now=now).results[0]
    shifted = make_engine({"t": (cfg, pd.DataFrame({"x": rng.normal(3, 1, 5000)}))}).run_dataset("t", "2026-11-03", now=now).results[0]
    assert same.passed and shifted.status == Status.FAILED
