"""Dataset loaders. Heavy / optional dependencies are imported lazily."""
from __future__ import annotations

import os
import sqlite3
from typing import Callable

import pandas as pd

from sentinel.core.config import ConfigError, DatasetConfig

_REGISTRY: dict[str, Callable[[DatasetConfig], pd.DataFrame]] = {}


def register_connector(name: str):
    def deco(fn):
        _REGISTRY[name] = fn
        return fn
    return deco


@register_connector("csv")
def _csv(cfg: DatasetConfig) -> pd.DataFrame:
    if not cfg.path:
        raise ConfigError(f"{cfg.name}: csv source needs 'path'")
    return pd.read_csv(cfg.path)


@register_connector("parquet")
def _parquet(cfg: DatasetConfig) -> pd.DataFrame:
    if not cfg.path:
        raise ConfigError(f"{cfg.name}: parquet source needs 'path'")
    return pd.read_parquet(cfg.path)


@register_connector("sqlite")
def _sqlite(cfg: DatasetConfig) -> pd.DataFrame:
    if not cfg.path:
        raise ConfigError(f"{cfg.name}: sqlite source needs 'path'")
    with sqlite3.connect(cfg.path) as conn:
        return pd.read_sql_query(cfg.query or f"SELECT * FROM {cfg.table}", conn)


@register_connector("postgres")
def _postgres(cfg: DatasetConfig) -> pd.DataFrame:
    import psycopg2  # lazy

    dsn = cfg.raw.get("dsn") or os.environ.get("SENTINEL_SOURCE_DSN")
    if not dsn:
        raise ConfigError(f"{cfg.name}: set 'dsn' or SENTINEL_SOURCE_DSN")
    with psycopg2.connect(dsn) as conn:
        return pd.read_sql_query(cfg.query or f"SELECT * FROM {cfg.table}", conn)


@register_connector("snowflake")
def _snowflake(cfg: DatasetConfig) -> pd.DataFrame:
    from sentinel.integrations.snowflake.connector import read_snowflake

    return read_snowflake(cfg)


def load_dataset(cfg: DatasetConfig) -> pd.DataFrame:
    try:
        loader = _REGISTRY[cfg.source]
    except KeyError as exc:
        raise ConfigError(f"no connector for source '{cfg.source}'") from exc
    return loader(cfg)
