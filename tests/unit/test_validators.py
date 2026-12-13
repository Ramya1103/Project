import numpy as np
import pandas as pd

from sentinel.core.models import Status


def run(make_engine, df, validations, now, **extra):
    eng = make_engine({"t": ({"validations": validations, **extra}, df)})
    return eng.run_dataset("t", logical_date="2026-12-05", now=now)


def only(report, name):
    return next(r for r in report.results if r.name == name)


def test_not_null_counts_nulls_and_blank_strings(make_engine, now):
    df = pd.DataFrame({"c": ["a", None, "  ", "b"]})
    r = only(run(make_engine, df, [{"type": "not_null", "column": "c"}], now), "not_null:c")
    assert r.status == Status.FAILED and r.failed_rows == 2


def test_threshold_percent_tolerates_small_error_rate(make_engine, now):
    df = pd.DataFrame({"c": [1.0] * 99 + [np.nan]})
    r = only(run(make_engine, df, [{"type": "not_null", "column": "c", "threshold_percent": 2}], now), "not_null:c")
    assert r.status == Status.PASSED


def test_unique_reports_surplus_rows_not_all_group_members(make_engine, now):
    df = pd.DataFrame({"k": [1, 1, 1, 2]})
    r = only(run(make_engine, df, [{"type": "unique", "column": "k"}], now), "unique:k")
    assert r.failed_rows == 2 and r.details["rows_in_duplicate_groups"] == 3


def test_composite_unique(make_engine, now):
    df = pd.DataFrame({"a": [1, 1, 2], "b": ["x", "y", "x"]})
    r = only(run(make_engine, df, [{"type": "unique", "columns": ["a", "b"]}], now), "unique:a,b")
    assert r.status == Status.PASSED


def test_positive_rejects_zero_and_negative_but_allow_zero_works(make_engine, now):
    df = pd.DataFrame({"x": [1, 0, -5, 3]})
    assert only(run(make_engine, df, [{"type": "positive", "column": "x"}], now), "positive:x").failed_rows == 2
    assert only(run(make_engine, df, [{"type": "positive", "column": "x", "allow_zero": True}], now), "positive:x").failed_rows == 1


def test_range_and_accepted_values_and_regex(make_engine, now):
    df = pd.DataFrame({"n": [1, 50, 200], "s": ["a", "b", "z"], "e": ["a@b.com", "bad", "c@d.org"]})
    rep = run(make_engine, df, [
        {"type": "range", "column": "n", "min": 0, "max": 100},
        {"type": "accepted_values", "column": "s", "values": ["a", "b"]},
        {"type": "regex", "column": "e", "pattern": r"[^@]+@[^@]+\.[a-z]+"},
    ], now)
    assert [only(rep, n).failed_rows for n in ("range:n", "accepted_values:s", "regex:e")] == [1, 1, 1]


def test_expression_business_rule(make_engine, now):
    df = pd.DataFrame({"paid": [10, 20, 5], "total": [10, 20, 10]})
    r = only(run(make_engine, df, [{"type": "expression", "name": "fully_paid", "condition": "paid >= total"}], now), "fully_paid")
    assert r.failed_rows == 1


def test_referential_handles_float_vs_int_keys(make_engine, store, now):
    parent = pd.DataFrame({"id": [1, 2, 3]})
    child = pd.DataFrame({"pid": [1.0, 2.0, np.nan, 99.0]})  # NaN forces float dtype
    eng = make_engine({
        "parent": ({}, parent),
        "child": ({"validations": [{"type": "referential", "column": "pid", "reference_dataset": "parent",
                                     "reference_column": "id"}]}, child)})
    r = only(eng.run_dataset("child", "2026-12-05", now=now), "referential:pid")
    assert r.failed_rows == 1  # only 99; NaN is not an orphan (not_null handles it)


def test_freshness_pass_and_fail(make_engine, now):
    fresh = pd.DataFrame({"ts": pd.to_datetime(["2026-12-05 11:45"])})
    stale = pd.DataFrame({"ts": pd.to_datetime(["2026-12-05 09:00"])})
    cfg = {"freshness": {"timestamp_column": "ts", "maximum_delay_minutes": 30}}
    assert only(make_engine({"t": (cfg, fresh)}).run_dataset("t", "2026-12-05", now=now), "freshness").passed
    bad = only(make_engine({"t": (cfg, stale)}).run_dataset("t", "2026-12-05", now=now), "freshness")
    assert bad.status == Status.FAILED and bad.observed == 180.0


def test_broken_rule_becomes_error_result_and_does_not_hide_others(make_engine, now):
    df = pd.DataFrame({"a": [1, 2]})
    rep = run(make_engine, df, [{"type": "not_null", "column": "missing"}, {"type": "unique", "column": "a"}], now)
    assert only(rep, "not_null:missing").status == Status.ERROR
    assert only(rep, "unique:a").passed


def test_unknown_check_type_is_reported_not_raised(make_engine, now):
    rep = run(make_engine, pd.DataFrame({"a": [1]}), [{"type": "nonsense"}], now)
    assert rep.results[0].status == Status.ERROR


def test_duplicate_rule_names_do_not_collide(make_engine, now):
    df = pd.DataFrame({"a": [1, 2]})
    rep = run(make_engine, df, [{"type": "range", "column": "a", "min": 0}, {"type": "range", "column": "a", "max": 5}], now)
    assert len({r.name for r in rep.results}) == 2
