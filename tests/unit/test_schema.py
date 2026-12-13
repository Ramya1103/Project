import pandas as pd

from sentinel.core.models import Status
from sentinel.validation.schema_validator import diff_schema, infer_schema


def test_infer_schema_families():
    df = pd.DataFrame({"i": [1], "f": [1.5], "s": ["x"], "b": [True], "d": pd.to_datetime(["2026-01-01"])})
    assert infer_schema(df) == {"i": "integer", "f": "float", "s": "string", "b": "boolean", "d": "datetime"}


def test_diff_classifies_changes():
    d = diff_schema({"a": "integer", "b": "string", "c": "integer"}, {"a": "string", "b": "string", "d": "float", "c": "float"})
    assert d["breaking_type_changes"] == [("a", "integer", "string")]
    assert d["compatible_type_changes"] == [("c", "integer", "float")]
    assert d["added"] == ["d"] and d["removed"] == []


def test_missing_required_column_fails(make_engine, now):
    df = pd.DataFrame({"a": [1]})
    eng = make_engine({"t": ({"schema": {"required_columns": ["a", "b"]}}, df)})
    r = eng.run_dataset("t", "2026-12-05", now=now).results[0]
    assert r.status == Status.FAILED and "b" in r.message


def test_declared_type_mismatch(make_engine, now):
    df = pd.DataFrame({"customer_id": ["C1", "C2"]})
    eng = make_engine({"t": ({"schema": {"columns": {"customer_id": "integer"}}}, df)})
    assert eng.run_dataset("t", "2026-12-05", now=now).results[0].status == Status.FAILED


def test_drift_detected_against_pinned_baseline_and_accept_resets(make_engine, store, now):
    cfg = {"schema": {"required_columns": ["id"]}}
    good = pd.DataFrame({"id": [1, 2], "v": [1.0, 2.0]})
    eng = make_engine({"t": (cfg, good)})
    assert eng.run_dataset("t", "2026-12-01", now=now).results[0].passed      # baseline pinned

    broken = pd.DataFrame({"id": ["a", "b"], "v": [1.0, 2.0]})                # int -> string
    eng = make_engine({"t": (cfg, broken)})
    r = eng.run_dataset("t", "2026-12-02", now=now).results[0]
    assert r.status == Status.FAILED and "id integer->string" in r.message
    assert eng.run_dataset("t", "2026-12-03", now=now).results[0].status == Status.FAILED  # still failing, not auto-accepted

    assert store.accept_latest_schema("t")
    assert eng.run_dataset("t", "2026-12-04", now=now).results[0].passed


def test_additive_column_is_compatible(make_engine, store, now):
    cfg = {"schema": {"required_columns": ["id"]}}
    make_engine({"t": (cfg, pd.DataFrame({"id": [1]}))}).run_dataset("t", "2026-12-01", now=now)
    r = make_engine({"t": (cfg, pd.DataFrame({"id": [1], "new": [2]}))}).run_dataset("t", "2026-12-02", now=now).results[0]
    assert r.passed and "new columns" in r.message


def test_removed_column_is_breaking(make_engine, store, now):
    make_engine({"t": ({"schema": {"detect_drift": True}}, pd.DataFrame({"id": [1], "x": [1]}))}).run_dataset("t", "2026-12-01", now=now)
    r = make_engine({"t": ({"schema": {"detect_drift": True}}, pd.DataFrame({"id": [1]}))}).run_dataset("t", "2026-12-02", now=now).results[0]
    assert r.status == Status.FAILED and "removed" in r.message
