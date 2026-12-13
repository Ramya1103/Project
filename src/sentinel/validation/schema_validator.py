"""Schema validation: required columns, declared types and drift against a pinned baseline."""
from __future__ import annotations

import pandas as pd
from pandas.api import types as pdt

from sentinel.core.models import Status
from sentinel.core.registry import CheckContext, register_check
from sentinel.validation.base import make_result


def type_family(series: pd.Series) -> str:
    dtype = series.dtype
    if pdt.is_bool_dtype(dtype):
        return "boolean"
    if pdt.is_integer_dtype(dtype):
        return "integer"
    if pdt.is_float_dtype(dtype):
        return "float"
    if pdt.is_datetime64_any_dtype(dtype):
        return "datetime"
    return "string"


def infer_schema(df: pd.DataFrame) -> dict[str, str]:
    return {c: type_family(df[c]) for c in df.columns}


COMPATIBLE = {("integer", "float")}  # widening is a compatible evolution


def diff_schema(baseline: dict[str, str], current: dict[str, str]) -> dict[str, list]:
    removed = sorted(set(baseline) - set(current))
    added = sorted(set(current) - set(baseline))
    changed = [(c, baseline[c], current[c]) for c in sorted(set(baseline) & set(current)) if baseline[c] != current[c]]
    breaking = [t for t in changed if (t[1], t[2]) not in COMPATIBLE]
    compatible = [t for t in changed if (t[1], t[2]) in COMPATIBLE]
    return {"removed": removed, "added": added, "breaking_type_changes": breaking,
            "compatible_type_changes": compatible}


@register_check("schema")
def schema_check(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    """Run once per dataset (the engine builds this spec from the ``schema:`` block)."""
    problems: list[str] = []
    current = infer_schema(df)
    required = spec.get("required_columns", [])
    missing = [c for c in required if c not in df.columns]
    if missing:
        problems.append(f"missing required columns: {missing}")

    declared = spec.get("columns", {}) or {}
    for col, want in declared.items():
        have = current.get(col)
        if have is not None and have != want and not (want == "float" and have == "integer"):
            problems.append(f"column '{col}' is {have}, expected {want}")

    drift: dict = {}
    if ctx.store is not None and spec.get("detect_drift", True):
        baseline = ctx.store.pinned_schema(ctx.dataset)
        if baseline is None:
            ctx.store.save_schema(ctx.dataset, current, pinned=True)  # first sighting becomes the baseline
        else:
            drift = diff_schema(baseline, current)
            if drift["removed"]:
                problems.append(f"columns removed since baseline: {drift['removed']}")
            if drift["breaking_type_changes"]:
                problems.append("breaking type changes: " + ", ".join(
                    f"{c} {a}->{b}" for c, a, b in drift["breaking_type_changes"]))
            if drift["added"] or drift["compatible_type_changes"] or problems:
                ctx.store.save_schema(ctx.dataset, current, pinned=False)  # kept for review/accept

    status = Status.FAILED if problems else Status.PASSED
    result = make_result(spec, ctx, status=status,
                         message="; ".join(problems) if problems else "schema matches expectations",
                         observed=len(problems), expected="no schema violations",
                         details={"current_schema": current, "drift": drift})
    # purely additive columns are a heads-up, not a hard failure
    if status == Status.PASSED and drift.get("added"):
        result.message = f"new columns detected (compatible): {drift['added']}"
        result.details["note"] = "additive change"
    return result
