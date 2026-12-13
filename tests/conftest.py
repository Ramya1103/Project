from datetime import datetime, timezone

import pandas as pd
import pytest

import sentinel.validation  # noqa: F401
from sentinel.core.config import DatasetConfig, SentinelConfig
from sentinel.core.engine import SentinelEngine
from sentinel.storage.store import connect_store

NOW = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def now():
    return NOW


@pytest.fixture
def store():
    s = connect_store("sqlite:///:memory:")
    yield s
    s.close()


@pytest.fixture
def make_engine(store):
    """Build an engine over in-memory dataframes: make_engine({'orders': (cfg_dict, df)})."""
    def _make(datasets: dict, lineage=None):
        frames, cfgs = {}, {}
        for name, (cfg, df) in datasets.items():
            frames[name] = df
            cfgs[name] = DatasetConfig(name=name, source="dataframe", freshness=cfg.get("freshness", {}),
                                       schema=cfg.get("schema", {}), validations=cfg.get("validations", []), raw=cfg)
        config = SentinelConfig(datasets=cfgs, lineage=lineage or {})
        return SentinelEngine(config, store, loader=lambda c: frames[c.name])
    return _make


@pytest.fixture
def orders_df():
    return pd.DataFrame({
        "order_id": [1, 2, 3, 4],
        "customer_id": [10, 11, 12, 13],
        "order_amount": [10.0, 20.0, 30.5, 99.9],
        "updated_at": pd.to_datetime(["2026-12-05 11:50"] * 4),
    })
