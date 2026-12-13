"""Completeness and value-level validity rules."""
from __future__ import annotations

import pandas as pd

from sentinel.core.registry import CheckContext, register_check
from sentinel.validation.base import require_column, row_rule_result


@register_check("not_null")
def not_null(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    col = require_column(df, spec.get("column"))
    mask = df[col].isna()
    if pd.api.types.is_object_dtype(df[col]) or pd.api.types.is_string_dtype(df[col]):
        # empty / whitespace-only strings count as missing too
        mask = mask | (df[col].fillna("x").astype(str).str.strip() == "")
    return row_rule_result(spec, ctx, df, mask, "are null/empty", "0 null values")


@register_check("positive")
def positive(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    col = require_column(df, spec.get("column"))
    values = pd.to_numeric(df[col], errors="coerce")
    allow_zero = bool(spec.get("allow_zero", False))
    # NaN is reported by not_null; here only present-but-invalid values count
    bad = (values < 0) | ((values == 0) & (not allow_zero)) | (values.isna() & df[col].notna())
    return row_rule_result(spec, ctx, df, bad, "are not positive/numeric", "value > 0")


@register_check("range")
def value_range(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    col = require_column(df, spec.get("column"))
    values = pd.to_numeric(df[col], errors="coerce")
    lo, hi = spec.get("min"), spec.get("max")
    bad = pd.Series(False, index=df.index)
    if lo is not None:
        bad |= values < lo
    if hi is not None:
        bad |= values > hi
    return row_rule_result(spec, ctx, df, bad, "are outside the allowed range", f"{lo} <= value <= {hi}")


@register_check("accepted_values")
def accepted_values(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    col = require_column(df, spec.get("column"))
    allowed = set(spec["values"])
    bad = df[col].notna() & ~df[col].isin(allowed)
    return row_rule_result(spec, ctx, df, bad, "have unexpected values", f"in {sorted(map(str, allowed))}")


@register_check("regex")
def regex(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    col = require_column(df, spec.get("column"))
    ok = df[col].astype(str).str.fullmatch(spec["pattern"])
    bad = df[col].notna() & ~ok.fillna(False)
    return row_rule_result(spec, ctx, df, bad, "do not match the pattern", spec["pattern"])


@register_check("expression")
def expression(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    """Business rule as a pandas expression that every row must satisfy, e.g.
    ``order_delivered_at >= order_timestamp`` or ``payment_value <= order_amount * 1.5``."""
    cond = spec.get("condition")
    if not cond:
        raise ValueError("'condition' is required")
    ok = df.eval(cond, engine="python")
    bad = ~ok.fillna(False).astype(bool)
    return row_rule_result(spec, ctx, df, bad, f"violate rule `{cond}`", cond, sample_cols=list(df.columns[:4]))
