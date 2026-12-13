"""Data freshness / SLA monitor: how old is the newest record versus the agreed delay?"""
from __future__ import annotations

import pandas as pd

from sentinel.core.models import Status
from sentinel.core.registry import CheckContext, register_check
from sentinel.validation.base import make_result


def freshness_lag_minutes(df: pd.DataFrame, column: str, now) -> float | None:
    ts = pd.to_datetime(df[column], errors="coerce", utc=True)
    latest = ts.max()
    if pd.isna(latest):
        return None
    return (pd.Timestamp(now).tz_convert("UTC") - latest).total_seconds() / 60.0


@register_check("freshness")
def freshness(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    col = spec.get("timestamp_column")
    if col not in df.columns:
        raise KeyError(f"timestamp column '{col}' not found")
    max_delay = float(spec.get("maximum_delay_minutes", 60))
    lag = freshness_lag_minutes(df, col, ctx.now)
    if lag is None:
        return make_result(spec, ctx, status=Status.FAILED, message=f"no valid timestamps in '{col}'",
                           expected=f"newest record <= {max_delay:g} min old")
    ok = lag <= max_delay
    if ctx.store is not None:
        ctx.store.record_metric(ctx.dataset, ctx.logical_date, "freshness_lag_minutes", lag)
    return make_result(
        spec, ctx, status=Status.PASSED if ok else Status.FAILED,
        message=(f"newest record is {lag:.1f} min old" + ("" if ok else f" (SLA {max_delay:g} min)")),
        observed=round(lag, 2), expected=f"<= {max_delay:g} min",
        details={"lag_minutes": round(lag, 2), "sla_minutes": max_delay, "column": col},
    )
