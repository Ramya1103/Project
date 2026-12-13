"""Pluggable check registry: add a new validation type with a decorator, no engine changes."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

import pandas as pd

from sentinel.core.models import CheckResult


@dataclass
class CheckContext:
    """Everything a check may need besides the dataframe and its spec."""

    dataset: str
    now: datetime
    logical_date: str
    store: Any = None                      # MetadataStore (history-based checks)
    reference_loader: Callable[[str], pd.DataFrame] | None = None
    dataset_config: Any = None
    defaults: dict[str, Any] = field(default_factory=dict)


CheckFn = Callable[[pd.DataFrame, dict, CheckContext], "CheckResult | list[CheckResult]"]
_CHECKS: dict[str, CheckFn] = {}


def register_check(*names: str):
    def deco(fn: CheckFn) -> CheckFn:
        for n in names:
            _CHECKS[n] = fn
        return fn
    return deco


def get_check(name: str) -> CheckFn:
    if name not in _CHECKS:
        raise KeyError(f"unknown validation type '{name}'. Available: {sorted(_CHECKS)}")
    return _CHECKS[name]


def available_checks() -> list[str]:
    return sorted(_CHECKS)
