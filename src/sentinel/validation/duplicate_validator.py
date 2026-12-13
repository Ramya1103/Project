"""Uniqueness checks (single or composite keys)."""
from __future__ import annotations

import pandas as pd

from sentinel.core.registry import CheckContext, register_check
from sentinel.validation.base import row_rule_result


@register_check("unique")
def unique(df: pd.DataFrame, spec: dict, ctx: CheckContext):
    cols = spec.get("columns") or [spec.get("column")]
    if not cols or any(c not in df.columns for c in cols):
        raise KeyError(f"unique: columns {cols} not all present")
    # keep=False flags every member of a duplicate group; report the surplus as the headline count
    group_flag = df.duplicated(subset=cols, keep=False)
    surplus = df.duplicated(subset=cols, keep="first")
    res = row_rule_result(spec, ctx, df, surplus, "are duplicates of an earlier row", "0 duplicate keys",
                          sample_cols=cols)
    res.details["rows_in_duplicate_groups"] = int(group_flag.sum())
    return res
