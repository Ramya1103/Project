"""Synthetic e-commerce data (Olist-shaped) with *controlled* defects for demos and tests.

Real datasets (Olist, BankSim, NYC Taxi) plug in through the same CSV/Parquet connectors;
see docs/DATASETS.md. Synthetic data is used by default so the project runs offline.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

DEFECTS = ("duplicate_orders", "null_customers", "negative_amounts", "orphan_customers", "volume_drop",
           "stale_data", "schema_change", "amount_drift", "invalid_payment_type")


@dataclass
class Frames:
    customers: pd.DataFrame
    orders: pd.DataFrame
    payments: pd.DataFrame
    injected: dict[str, int] = field(default_factory=dict)


def generate(now: datetime, n_orders: int = 20_000, n_customers: int = 5_000, seed: int = 7,
             defects: tuple[str, ...] = ()) -> Frames:
    rng = np.random.default_rng(seed)
    unknown = set(defects) - set(DEFECTS)
    if unknown:
        raise ValueError(f"unknown defects: {sorted(unknown)}")
    injected: dict[str, int] = {}

    customers = pd.DataFrame({
        "customer_id": np.arange(1, n_customers + 1),
        "email": [f"user{i}@example.com" for i in range(1, n_customers + 1)],
        "state": rng.choice(["SP", "RJ", "MG", "RS", "BA"], n_customers),
    })

    if "volume_drop" in defects:
        n_orders = int(n_orders * 0.55)
        injected["volume_drop"] = n_orders
    ts = pd.Timestamp(now).tz_localize(None)
    order_ts = ts - pd.to_timedelta(rng.uniform(0, 24 * 60, n_orders), unit="m")
    updated = order_ts + pd.to_timedelta(rng.uniform(0, 2, n_orders), unit="m")
    updated = updated.where(updated <= ts - pd.Timedelta(minutes=2), ts - pd.Timedelta(minutes=2))
    amount = np.round(rng.lognormal(mean=4.0, sigma=0.6, size=n_orders), 2)
    if "amount_drift" in defects:  # e.g. currency unit change: values suddenly 10x
        amount = np.round(amount * 10, 2)
        injected["amount_drift"] = n_orders
    orders = pd.DataFrame({
        "order_id": np.arange(100_000, 100_000 + n_orders),
        "customer_id": rng.integers(1, n_customers + 1, n_orders),
        "order_amount": amount,
        "order_status": rng.choice(["delivered", "shipped", "processing", "canceled"], n_orders, p=[.6, .2, .15, .05]),
        "order_timestamp": order_ts,
        "updated_at": updated,
    })

    def pick(frac: float) -> np.ndarray:
        return rng.choice(len(orders), max(1, int(len(orders) * frac)), replace=False)

    if "duplicate_orders" in defects:
        dup = orders.iloc[pick(0.02)]
        orders = pd.concat([orders, dup], ignore_index=True)
        injected["duplicate_orders"] = len(dup)
    if "null_customers" in defects:
        idx = pick(0.015)
        orders = orders.astype({"customer_id": "float64"})
        orders.loc[orders.index[idx], "customer_id"] = np.nan
        injected["null_customers"] = len(idx)
    if "negative_amounts" in defects:
        idx = pick(0.005)
        orders.loc[orders.index[idx], "order_amount"] = -orders.loc[orders.index[idx], "order_amount"]
        injected["negative_amounts"] = len(idx)
    if "orphan_customers" in defects:
        idx = pick(0.01)
        orders = orders.astype({"customer_id": "float64"})
        orders.loc[orders.index[idx], "customer_id"] = 900_000 + np.arange(len(idx))
        injected["orphan_customers"] = len(idx)
    if "stale_data" in defects:
        shift = pd.Timedelta(hours=2)
        orders["updated_at"] -= shift
        orders["order_timestamp"] -= shift
        injected["stale_data"] = len(orders)
    if "schema_change" in defects:  # upstream switches customer_id INTEGER -> STRING
        orders["customer_id"] = orders["customer_id"].map(lambda v: None if pd.isna(v) else f"C{int(v)}")
        injected["schema_change"] = len(orders)

    n_pay = len(orders)
    payments = pd.DataFrame({
        "payment_id": np.arange(1, n_pay + 1),
        "order_id": orders["order_id"].to_numpy(),
        "payment_type": rng.choice(["credit_card", "boleto", "voucher", "debit_card"], n_pay, p=[.7, .2, .05, .05]),
        "payment_value": np.round(orders["order_amount"].abs().to_numpy() * rng.uniform(0.98, 1.02, n_pay), 2),
        "created_at": orders["updated_at"].to_numpy(),
    })
    if "invalid_payment_type" in defects:
        idx = rng.choice(n_pay, max(1, n_pay // 100), replace=False)
        payments.loc[idx, "payment_type"] = "crypto_unverified"
        injected["invalid_payment_type"] = len(idx)
    return Frames(customers, orders, payments, injected)


def write_csvs(frames: Frames, out_dir: str | Path) -> None:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    frames.customers.to_csv(out / "customers.csv", index=False)
    frames.orders.to_csv(out / "orders.csv", index=False)
    frames.payments.to_csv(out / "payments.csv", index=False)
