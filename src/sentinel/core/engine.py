"""The Sentinel validation engine: config in, structured report out."""
from __future__ import annotations

import hashlib
import logging
import time
from datetime import datetime
from typing import Callable

import pandas as pd

import sentinel.validation  # noqa: F401  (registers built-in checks)
from sentinel.core.config import DatasetConfig, SentinelConfig
from sentinel.core.connectors import load_dataset
from sentinel.core.lineage import downstream_impact
from sentinel.core.models import DatasetReport, Severity, Status, utcnow
from sentinel.core.registry import CheckContext, get_check
from sentinel.validation.base import check_name, error_result, make_result

log = logging.getLogger("sentinel.engine")


def make_run_id(dataset: str, logical_date: str) -> str:
    """Deterministic: the same dataset + logical date always maps to the same run (idempotent retries)."""
    return hashlib.sha1(f"{dataset}|{logical_date}".encode()).hexdigest()[:16]


class SentinelEngine:
    def __init__(self, config: SentinelConfig, store=None, loader: Callable[[DatasetConfig], pd.DataFrame] = load_dataset):
        self.config = config
        self.store = store
        self._loader = loader
        self._cache: dict[str, pd.DataFrame] = {}

    # -- data access ---------------------------------------------------------------------------
    def _load(self, name: str) -> pd.DataFrame:
        if name not in self._cache:
            self._cache[name] = self._loader(self.config.dataset(name))
        return self._cache[name]

    # -- execution -----------------------------------------------------------------------------
    def build_specs(self, cfg: DatasetConfig) -> list[dict]:
        specs: list[dict] = []
        if cfg.schema:
            specs.append({"type": "schema", "name": "schema", **cfg.schema})
        if cfg.freshness:
            specs.append({"type": "freshness", "name": "freshness", **cfg.freshness})
        specs.extend(dict(v) for v in cfg.validations)
        names = [check_name(s) for s in specs]
        dupes = {n for n in names if names.count(n) > 1}
        if dupes:  # two rules with the same auto-name would overwrite each other in the store
            seen: dict[str, int] = {}
            for s in specs:
                n = check_name(s)
                if n in dupes:
                    seen[n] = seen.get(n, 0) + 1
                    s["name"] = f"{n}#{seen[n]}"
        return specs

    def run_dataset(self, name: str, logical_date: str | None = None, df: pd.DataFrame | None = None,
                    now: datetime | None = None, persist: bool = True) -> DatasetReport:
        cfg = self.config.dataset(name)
        now = now or utcnow()
        logical_date = logical_date or now.date().isoformat()
        report = DatasetReport(run_id=make_run_id(name, logical_date), dataset=name,
                               logical_date=logical_date, started_at=now)
        t0 = time.perf_counter()

        try:
            if df is None:
                if cfg.engine == "spark":
                    from sentinel.integrations.spark.spark_validator import run_spark_dataset
                    return run_spark_dataset(self, cfg, logical_date, now, persist)
                df = self._load(name)
        except Exception as exc:  # the source itself is unreachable: that is a critical finding
            log.exception("could not load dataset %s", name)
            report.results.append(make_result({"type": "source", "name": "source_available"},
                                              self._ctx(cfg, now, logical_date), status=Status.ERROR,
                                              message=f"could not load dataset: {exc}"))
            report.results[-1].severity = Severity.CRITICAL
            return self._finish(report, t0, persist, cfg)

        report.records = len(df)
        ctx = self._ctx(cfg, now, logical_date)
        for spec in self.build_specs(cfg):
            started = time.perf_counter()
            try:
                out = get_check(spec["type"])(df, spec, ctx)
                results = out if isinstance(out, list) else [out]
            except Exception as exc:  # one broken rule must not hide every other finding
                log.warning("check %s failed to execute: %s", check_name(spec), exc)
                results = [error_result(spec, ctx, exc)]
            elapsed = (time.perf_counter() - started) * 1000
            for r in results:
                r.duration_ms = round(elapsed, 2)
            report.results.extend(results)
        return self._finish(report, t0, persist, cfg)

    def _ctx(self, cfg: DatasetConfig, now: datetime, logical_date: str) -> CheckContext:
        return CheckContext(dataset=cfg.name, now=now, logical_date=logical_date, store=self.store,
                            reference_loader=self._load, dataset_config=cfg, defaults=self.config.defaults)

    def _finish(self, report: DatasetReport, t0: float, persist: bool, cfg: DatasetConfig) -> DatasetReport:
        report.finished_at = report.started_at + pd.Timedelta(seconds=time.perf_counter() - t0)
        report.downstream = downstream_impact(self.config.lineage, report.dataset)
        if persist and self.store is not None:
            self.store.save_report(report)
        return report

    def run_all(self, logical_date: str | None = None, only: list[str] | None = None,
                now: datetime | None = None) -> list[DatasetReport]:
        names = only or list(self.config.datasets)
        return [self.run_dataset(n, logical_date=logical_date, now=now) for n in names]
