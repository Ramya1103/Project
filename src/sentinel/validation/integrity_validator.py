"""Cross-dataset checks: referential integrity (orphan keys)."""
from __future__ import annotations

import pandas as pd

from sentinel.core.registry import CheckContext, register_check
from sentinel.validation.base import require_column, row_rule_result


def _keys(series: pd.Series) -> pd.Series:
    """Normalise join keys so 123 (int), 123.0 (float, e.g. after NaNs) and "123" all compare equal."""
    s = series.dropna()
    if pd.api.types.is_float_dtype(s.dtype):
        return s.map(lambda v: str(int(v)) if float(v).is_integer() else str(v))
    return s.astype(str).str.strip()


@register_check("referential")
def referential(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    col = require_column(df, spec.get("column"))
    ref_name, ref_col = spec["reference_dataset"], spec["reference_column"]
    if ctx.reference_loader is None:
        raise RuntimeError("no reference loader configured")
    ref = ctx.reference_loader(ref_name)
    if ref_col not in ref.columns:
        raise KeyError(f"reference column '{ref_col}' missing in '{ref_name}'")
    valid = set(_keys(ref[ref_col]))
    keys = _keys(df[col]).reindex(df.index)
    orphan = df[col].notna() & ~keys.isin(valid)
    return row_rule_result(spec, ctx, df, orphan, f"reference a missing {ref_name}.{ref_col}",
                           f"all values exist in {ref_name}.{ref_col}")
