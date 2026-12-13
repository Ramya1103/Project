"""Snowflake source connector (reads a table or query into pandas).

Credentials come from environment variables; nothing is hard-coded.
Requires ``pip install sentinel-data-observability[snowflake]``. Not exercised by the offline test-suite.
"""
from __future__ import annotations

import os

import pandas as pd

from sentinel.core.config import ConfigError, DatasetConfig


def read_snowflake(cfg: DatasetConfig) -> pd.DataFrame:
    import snowflake.connector  # lazy

    required = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    missing = [v for v in required if not os.getenv(v)]
    if missing:
        raise ConfigError(f"{cfg.name}: missing environment variables {missing}")
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"], warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"), role=os.getenv("SNOWFLAKE_ROLE"))
    try:
        cur = conn.cursor()
        cur.execute(cfg.query or f"SELECT * FROM {cfg.table}")
        df = cur.fetch_pandas_all()
        df.columns = [c.lower() for c in df.columns]  # Snowflake upper-cases unquoted identifiers
        return df
    finally:
        conn.close()
