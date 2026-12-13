"""Volume anomaly detection against historical baselines."""
from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd

from sentinel.core.models import Status
from sentinel.core.registry import CheckContext, register_check
from sentinel.observability.anomaly_detector import robust_zscore
from sentinel.validation.base import make_result


def _weekday(logical_date: str) -> int:
    return date.fromisoformat(logical_date).weekday()


@register_check("volume_anomaly")
def volume_anomaly(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    """Hard floor + percentage deviation from the historical median + robust z-score.

    ``seasonality: weekday`` compares against the same weekday when >= 3 such points exist,
    so a quiet Sunday is not flagged against a busy Monday baseline.
    """
    count = float(len(df))
    min_records = spec.get("minimum_records")
    max_dev = float(spec.get("maximum_deviation_percent", 40))
    min_hist = int(spec.get("min_history", 5))
    max_z = spec.get("max_zscore")

    history = ctx.store.metric_history(ctx.dataset, "row_count", before=ctx.logical_date, limit=60) if ctx.store else []
    baseline_pts = history
    basis = "all days"
    if spec.get("seasonality") == "weekday":
        same = [(d, v) for d, v in history if _weekday(d) == _weekday(ctx.logical_date)]
        if len(same) >= 3:
            baseline_pts, basis = same, "same weekday"
    values = [v for _, v in baseline_pts[:30]]

    problems: list[str] = []
    details: dict = {"records": int(count), "baseline_basis": basis, "history_points": len(values)}

    if min_records is not None and count < float(min_records):
        problems.append(f"{int(count)} records is below the minimum of {int(min_records)}")

    if len(values) >= min_hist:
        median = float(np.median(values))
        dev = 100.0 * (count - median) / median if median else (0.0 if count == 0 else float("inf"))
        details.update(baseline_median=median, deviation_percent=round(dev, 2))
        if abs(dev) > max_dev:
            problems.append(f"{int(count)} records deviates {dev:+.1f}% from baseline {median:,.0f} (limit ±{max_dev:g}%)")
        if max_z is not None:
            z = robust_zscore(count, values)
            if z is not None and abs(z) > float(max_z):
                problems.append(f"robust z-score {z:.1f} exceeds {float(max_z):g}")
        msg_ok = f"{int(count)} records, {dev:+.1f}% vs baseline {median:,.0f}"
    else:
        msg_ok = f"{int(count)} records; baseline warming up ({len(values)}/{min_hist} runs)"
        details["warming_up"] = True

    # Anomalous days are recorded too (audit trail, and genuine level shifts must eventually be learned);
    # the median baseline keeps a handful of bad days from moving the reference.
    if ctx.store is not None:
        ctx.store.record_metric(ctx.dataset, ctx.logical_date, "row_count", count)

    return make_result(spec, ctx, status=Status.FAILED if problems else Status.PASSED,
                       message="; ".join(problems) if problems else msg_ok, observed=int(count),
                       expected=f"±{max_dev:g}% of baseline, >= {min_records or 0} records", details=details)
