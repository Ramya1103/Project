"""Shared helpers for check implementations."""
from __future__ import annotations

from typing import Any

import pandas as pd

from sentinel.core.models import CheckResult, Severity, Status
from sentinel.core.registry import CheckContext

DEFAULT_SEVERITY = {
    "not_null": "critical", "unique": "critical", "referential": "critical", "schema": "critical",
    "positive": "critical", "range": "warning", "accepted_values": "warning", "regex": "warning",
    "expression": "warning", "freshness": "warning", "volume_anomaly": "critical",
    "metric_anomaly": "warning", "distribution_drift": "warning",
}

DIMENSION = {
    "not_null": "completeness", "unique": "uniqueness", "referential": "consistency", "schema": "schema",
    "positive": "validity", "range": "validity", "accepted_values": "validity", "regex": "validity",
    "expression": "validity", "freshness": "timeliness", "volume_anomaly": "volume",
    "metric_anomaly": "distribution", "distribution_drift": "distribution",
}


def severity_for(spec: dict[str, Any], check_type: str, ctx: CheckContext) -> Severity:
    configured = (ctx.defaults.get("severity") or {}).get(check_type)
    return Severity.parse(spec.get("severity"), Severity.parse(configured or DEFAULT_SEVERITY.get(check_type, "warning")))


def check_name(spec: dict[str, Any]) -> str:
    if spec.get("name"):
        return spec["name"]
    parts = [spec["type"]]
    col = spec.get("column") or spec.get("columns")
    if col:
        parts.append(",".join(col) if isinstance(col, list) else str(col))
    return ":".join(parts)


def make_result(spec: dict[str, Any], ctx: CheckContext, *, status: Status, message: str = "",
                observed: Any = None, expected: str | None = None, failed_rows: int | None = None,
                total_rows: int | None = None, details: dict | None = None) -> CheckResult:
    t = spec["type"]
    col = spec.get("column")
    if isinstance(spec.get("columns"), list):
        col = ",".join(spec["columns"])
    return CheckResult(
        dataset=ctx.dataset, check_type=t, name=check_name(spec), status=status,
        severity=severity_for(spec, t, ctx), message=message, column=col, observed=observed,
        expected=expected, dimension=DIMENSION.get(t, "validity"), failed_rows=failed_rows,
        total_rows=total_rows, details=details or {},
    )


def row_rule_result(spec: dict, ctx: CheckContext, df: pd.DataFrame, bad_mask: pd.Series, what: str,
                    expected: str, sample_cols: list[str] | None = None) -> CheckResult:
    """Standard pass/fail for row-level rules with an optional tolerance (threshold_percent)."""
    total = len(df)
    bad = int(bad_mask.sum())
    pct = (100.0 * bad / total) if total else 0.0
    threshold = float(spec.get("threshold_percent", 0))
    ok = pct <= threshold
    details: dict[str, Any] = {"bad_percent": round(pct, 4), "threshold_percent": threshold}
    if bad:
        cols = sample_cols or ([spec["column"]] if spec.get("column") in df.columns else list(df.columns[:3]))
        details["sample"] = df.loc[bad_mask, cols].head(5).astype(str).to_dict("records")
    return make_result(
        spec, ctx, status=Status.PASSED if ok else Status.FAILED,
        message=f"{bad} of {total} rows {what}" + (f" ({pct:.2f}%)" if bad else ""),
        observed=bad, expected=expected, failed_rows=bad, total_rows=total, details=details,
    )


def error_result(spec: dict, ctx: CheckContext, exc: Exception) -> CheckResult:
    return make_result(spec, ctx, status=Status.ERROR, message=f"check could not run: {exc}",
                       details={"exception": type(exc).__name__})


def require_column(df: pd.DataFrame, column: str | None) -> str:
    if not column:
        raise ValueError("'column' is required")
    if column not in df.columns:
        raise KeyError(f"column '{column}' not found (have: {list(df.columns)[:12]})")
    return column
