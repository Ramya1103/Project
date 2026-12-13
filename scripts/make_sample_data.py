"""Generate fresh sample CSVs (timestamps relative to now so freshness checks pass).

    python scripts/make_sample_data.py                      # clean data
    python scripts/make_sample_data.py --defects duplicate_orders null_customers stale_data
"""
import argparse
from datetime import datetime, timezone

from sentinel.datagen import DEFECTS, generate, write_csvs

ap = argparse.ArgumentParser()
ap.add_argument("--out", default="sample_data")
ap.add_argument("--orders", type=int, default=5000)
ap.add_argument("--defects", nargs="*", default=[], choices=DEFECTS)
a = ap.parse_args()
f = generate(datetime.now(timezone.utc), n_orders=a.orders, n_customers=max(500, a.orders // 4), defects=tuple(a.defects))
write_csvs(f, a.out)
print(f"wrote {a.out}/ (orders={len(f.orders)}) injected={f.injected or 'none'}")
