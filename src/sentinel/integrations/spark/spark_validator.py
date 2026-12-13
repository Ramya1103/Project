"""PySpark implementation of the core checks for datasets too large for pandas.

Supports: not_null, unique, positive, range, accepted_values, freshness, volume_anomaly
(the volume check reuses the same historical baseline as the pandas engine).
Every check is a single aggregation so the data is scanned once per rule and never collected to the driver.
"""
from __future__ import annotations

import time
from datetime import datetime
from typing import TYPE_CHECKING

import numpy as np

from sentinel.core.models import CheckResult, DatasetReport, Status
from sentinel.core.registry import CheckContext
from sentinel.validation.base import make_result

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame


def get_spark(app: str = "sentinel"):
    from pyspark.sql import SparkSession  # lazy

    return (SparkSession.builder.appName(app).master("local[*]")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "8").getOrCreate())


def _row_result(spec, ctx, bad: int, total: int, what: str, expected: str) -> CheckResult:
    pct = 100.0 * bad / total if total else 0.0
    thr = float(spec.get("threshold_percent", 0))
    return make_result(spec, ctx, status=Status.PASSED if pct <= thr else Status.FAILED,
                       message=f"{bad} of {total} rows {what}" + (f" ({pct:.2f}%)" if bad else ""),
                       observed=bad, expected=expected, failed_rows=bad, total_rows=total,
                       details={"bad_percent": round(pct, 4), "engine": "spark"})


def run_spark_checks(sdf: "DataFrame", specs: list[dict], ctx: CheckContext) -> list[CheckResult]:
    from pyspark.sql import functions as F

    total = sdf.count()
    results: list[CheckResult] = []
    for spec in specs:
        t = spec["type"]
        started = time.perf_counter()
        try:
            if t == "not_null":
                c = spec["column"]
                bad = sdf.filter(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")).count()
                res = _row_result(spec, ctx, bad, total, "are null/empty", "0 null values")
            elif t == "unique":
                cols = spec.get("columns") or [spec["column"]]
                distinct = sdf.select(*cols).distinct().count()
                res = _row_result(spec, ctx, total - distinct, total, "are duplicates of an earlier row", "0 duplicate keys")
            elif t == "positive":
                c = spec["column"]
                cond = (F.col(c) <= 0) if not spec.get("allow_zero") else (F.col(c) < 0)
                res = _row_result(spec, ctx, sdf.filter(cond).count(), total, "are not positive", "value > 0")
            elif t == "range":
                c, lo, hi = spec["column"], spec.get("min"), spec.get("max")
                cond = F.lit(False)
                if lo is not None:
                    cond = cond | (F.col(c) < lo)
                if hi is not None:
                    cond = cond | (F.col(c) > hi)
                res = _row_result(spec, ctx, sdf.filter(cond).count(), total, "are outside the range", f"{lo}..{hi}")
            elif t == "accepted_values":
                c = spec["column"]
                res = _row_result(spec, ctx, sdf.filter(F.col(c).isNotNull() & ~F.col(c).isin(spec["values"])).count(),
                                  total, "have unexpected values", "accepted values only")
            elif t == "freshness":
                c = spec["timestamp_column"]
                latest = sdf.agg(F.max(F.to_timestamp(F.col(c))).alias("m")).collect()[0]["m"]
                if latest is None:
                    res = make_result(spec, ctx, status=Status.FAILED, message="no valid timestamps")
                else:
                    lag = (ctx.now.replace(tzinfo=None) - latest.replace(tzinfo=None)).total_seconds() / 60
                    mx = float(spec.get("maximum_delay_minutes", 60))
                    res = make_result(spec, ctx, status=Status.PASSED if lag <= mx else Status.FAILED,
                                      message=f"newest record is {lag:.1f} min old", observed=round(lag, 2),
                                      expected=f"<= {mx:g} min")
            elif t == "volume_anomaly":
                hist = [v for _, v in ctx.store.metric_history(ctx.dataset, "row_count", before=ctx.logical_date)] if ctx.store else []
                problems = []
                if spec.get("minimum_records") is not None and total < spec["minimum_records"]:
                    problems.append(f"{total} records below minimum {spec['minimum_records']}")
                if len(hist) >= int(spec.get("min_history", 5)):
                    med = float(np.median(hist[:30]))
                    dev = 100 * (total - med) / med if med else 0.0
                    if abs(dev) > float(spec.get("maximum_deviation_percent", 40)):
                        problems.append(f"{total} records deviates {dev:+.1f}% from baseline {med:,.0f}")
                if ctx.store is not None:
                    ctx.store.record_metric(ctx.dataset, ctx.logical_date, "row_count", total)
                res = make_result(spec, ctx, status=Status.FAILED if problems else Status.PASSED,
                                  message="; ".join(problems) or f"{total} records within baseline", observed=total)
            else:
                res = make_result(spec, ctx, status=Status.SKIPPED, message=f"'{t}' not supported on the Spark engine")
        except Exception as exc:
            res = make_result(spec, ctx, status=Status.ERROR, message=f"check could not run: {exc}")
        res.duration_ms = round((time.perf_counter() - started) * 1000, 2)
        results.append(res)
    return results


def run_spark_dataset(engine, cfg, logical_date: str, now: datetime, persist: bool) -> DatasetReport:
    """Entry point used by the engine when a dataset declares ``engine: spark``."""
    from sentinel.core.engine import make_run_id

    spark = get_spark()
    fmt = cfg.source
    sdf = spark.read.parquet(cfg.path) if fmt == "parquet" else spark.read.option("header", True).option("inferSchema", True).csv(cfg.path)
    report = DatasetReport(run_id=make_run_id(cfg.name, logical_date), dataset=cfg.name, logical_date=logical_date, started_at=now)
    t0 = time.perf_counter()
    report.records = sdf.count()
    ctx = engine._ctx(cfg, now, logical_date)
    specs = engine.build_specs(cfg)
    if cfg.schema.get("required_columns"):
        specs = [s for s in specs if s["type"] != "schema"]
        missing = [c for c in cfg.schema["required_columns"] if c not in sdf.columns]
        report.results.append(make_result({"type": "schema", "name": "schema"}, ctx,
                                          status=Status.FAILED if missing else Status.PASSED,
                                          message=f"missing required columns: {missing}" if missing else "schema matches expectations"))
    report.results.extend(run_spark_checks(sdf, specs, ctx))
    return engine._finish(report, t0, persist, cfg)
