"""Statistical anomaly primitives and the metric / distribution drift checks."""
from __future__ import annotations

import math
from typing import Sequence

import numpy as np
import pandas as pd

from sentinel.core.models import Status
from sentinel.core.registry import CheckContext, register_check
from sentinel.validation.base import make_result, require_column

MAD_SCALE = 1.4826  # makes MAD comparable to a standard deviation for normal data


def robust_zscore(value: float, history: Sequence[float]) -> float | None:
    """Median/MAD z-score: resistant to the outliers that poison mean/std baselines."""
    h = np.asarray(history, dtype=float)
    if h.size < 3:
        return None
    med = float(np.median(h))
    mad = float(np.median(np.abs(h - med))) * MAD_SCALE
    if mad == 0:
        # flat history: any change is infinitely surprising, identical value is not
        return 0.0 if value == med else math.copysign(math.inf, value - med)
    return (value - med) / mad


def psi(expected_fracs: Sequence[float], actual_fracs: Sequence[float], eps: float = 1e-6) -> float:
    """Population Stability Index. <0.1 stable, 0.1-0.25 moderate shift, >0.25 major shift."""
    e = np.clip(np.asarray(expected_fracs, dtype=float), eps, None)
    a = np.clip(np.asarray(actual_fracs, dtype=float), eps, None)
    return float(np.sum((a - e) * np.log(a / e)))


def numeric_profile(series: pd.Series, bins: int = 10) -> dict:
    s = pd.to_numeric(series, errors="coerce").dropna()
    if s.empty:
        return {"count": 0}
    edges = np.unique(np.quantile(s, np.linspace(0, 1, bins + 1)))
    counts, _ = np.histogram(s, bins=edges) if len(edges) > 1 else (np.array([len(s)]), None)
    return {"count": int(len(s)), "mean": float(s.mean()), "std": float(s.std(ddof=0)),
            "edges": [float(x) for x in edges], "fractions": [float(c) / len(s) for c in counts]}


def fractions_against(edges: Sequence[float], series: pd.Series) -> list[float]:
    s = pd.to_numeric(series, errors="coerce").dropna()
    if s.empty or len(edges) < 2:
        return []
    e = list(edges)
    e[0], e[-1] = -np.inf, np.inf  # catch values outside the baseline range
    counts, _ = np.histogram(s, bins=e)
    return [float(c) / len(s) for c in counts]


_METRICS = {
    "mean": lambda s: float(pd.to_numeric(s, errors="coerce").mean()),
    "sum": lambda s: float(pd.to_numeric(s, errors="coerce").sum()),
    "null_rate": lambda s: float(s.isna().mean() * 100),
    "distinct_count": lambda s: float(s.nunique()),
}


@register_check("metric_anomaly")
def metric_anomaly(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    """Compare a column-level metric (mean/sum/null_rate/distinct_count) to its own history."""
    col = require_column(df, spec.get("column"))
    metric = spec.get("metric", "mean")
    value = _METRICS[metric](df[col])
    key = f"{metric}:{col}"
    max_z = float(spec.get("max_zscore", 4.0))
    min_hist = int(spec.get("min_history", 5))
    hist = [v for _, v in ctx.store.metric_history(ctx.dataset, key, before=ctx.logical_date)] if ctx.store else []
    if ctx.store is not None:
        ctx.store.record_metric(ctx.dataset, ctx.logical_date, key, value)
    if len(hist) < min_hist:
        return make_result(spec, ctx, status=Status.PASSED, observed=round(value, 4),
                           message=f"baseline warming up ({len(hist)}/{min_hist} runs)", expected="n/a",
                           details={"metric": key, "history_points": len(hist)})
    z = robust_zscore(value, hist)
    ok = z is not None and abs(z) <= max_z
    return make_result(spec, ctx, status=Status.PASSED if ok else Status.FAILED, observed=round(value, 4),
                       expected=f"|robust z| <= {max_z:g}",
                       message=f"{key}={value:.4g}, robust z={z:.2f}" if z is not None and math.isfinite(z)
                       else f"{key}={value:.4g} deviates from a constant history",
                       details={"metric": key, "zscore": None if z is None or not math.isfinite(z) else round(z, 3),
                                "history_median": float(np.median(hist))})


@register_check("distribution_drift")
def distribution_drift(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    """PSI of today's numeric distribution against the previous run's decile bins."""
    col = require_column(df, spec.get("column"))
    max_psi = float(spec.get("max_psi", 0.25))
    prof = numeric_profile(df[col])
    prev = ctx.store.previous_profile(ctx.dataset, col, ctx.logical_date) if ctx.store else None
    if ctx.store is not None and prof.get("count"):
        ctx.store.save_profile(ctx.dataset, col, ctx.logical_date, prof)
    if not prev or not prof.get("count"):
        return make_result(spec, ctx, status=Status.PASSED, message="no previous profile to compare yet",
                           expected=f"PSI <= {max_psi:g}", details={"profile": {"mean": prof.get("mean")}})
    actual = fractions_against(prev["edges"], df[col])
    value = psi(prev["fractions"], actual) if actual else 0.0
    return make_result(spec, ctx, status=Status.PASSED if value <= max_psi else Status.FAILED,
                       observed=round(value, 4), expected=f"PSI <= {max_psi:g}",
                       message=f"PSI={value:.3f} (prev mean {prev['mean']:.3g} -> {prof['mean']:.3g})",
                       details={"psi": round(value, 4), "prev_mean": prev["mean"], "mean": prof["mean"]})
