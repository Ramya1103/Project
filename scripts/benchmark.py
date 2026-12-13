"""Rough throughput benchmark: pandas vs Spark engine on N synthetic orders. Results are machine-dependent."""
import argparse
import os
import tempfile
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from sentinel.core.config import DatasetConfig, SentinelConfig
from sentinel.core.engine import SentinelEngine
from sentinel.storage.store import connect_store

ap = argparse.ArgumentParser(); ap.add_argument("--rows", type=int, default=1_000_000); a = ap.parse_args()
rng = np.random.default_rng(0); now = datetime.now(timezone.utc); n = a.rows
df = pd.DataFrame({"order_id": np.arange(n), "customer_id": rng.integers(1, 100_000, n),
                   "order_amount": rng.lognormal(4, .6, n).round(2),
                   "order_status": rng.choice(["delivered", "shipped", "processing", "canceled"], n),
                   "updated_at": pd.Timestamp(now).tz_localize(None) - pd.to_timedelta(rng.uniform(1, 20, n), unit="m")})
path = os.path.join(tempfile.mkdtemp(), "orders.csv"); df.to_csv(path, index=False)
rules = [{"type": "not_null", "column": "order_id"}, {"type": "unique", "column": "order_id"},
         {"type": "not_null", "column": "customer_id"}, {"type": "positive", "column": "order_amount"},
         {"type": "accepted_values", "column": "order_status", "values": ["delivered", "shipped", "processing", "canceled"]},
         {"type": "volume_anomaly", "minimum_records": 1000}]
fresh = {"timestamp_column": "updated_at", "maximum_delay_minutes": 30}
print(f"rows={n:,}  checks={len(rules)+1}  cpus={os.cpu_count()}")
for engine in ("pandas", "spark"):
    cfg = SentinelConfig(datasets={"o": DatasetConfig(name="o", source="csv", path=path, engine=engine, validations=rules, freshness=fresh)})
    t = time.perf_counter()
    rep = SentinelEngine(cfg, connect_store("sqlite:///:memory:")).run_dataset("o", "2026-12-05", now=now)
    print(f"{engine:7} total {time.perf_counter()-t:6.1f}s (includes CSV read)  status={rep.status} score={rep.quality_score}")
