"""Reusable Airflow operator: one task = one dataset validation. Requires apache-airflow at runtime."""
from __future__ import annotations

import os

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator

from sentinel.alerting.alert_manager import AlertManager
from sentinel.core.config import load_config
from sentinel.core.engine import SentinelEngine
from sentinel.integrations.aws.s3_store import S3ReportStore
from sentinel.reporting.report import console_summary
from sentinel.storage.store import connect_store


class SentinelQualityOperator(BaseOperator):
    """Validates ``dataset`` for the DAG run's logical date; fails the task on critical findings.

    Idempotent: the run id derives from dataset + ds, so Airflow retries overwrite rather than duplicate.
    """

    template_fields = ("logical_date",)

    def __init__(self, dataset: str, logical_date: str = "{{ ds }}", datasets_path: str = "config/datasets.yaml",
                 rules_path: str = "config/rules.yaml", lineage_path: str = "config/lineage.yaml",
                 fail_on_critical: bool = True, **kwargs) -> None:
        super().__init__(task_id=kwargs.pop("task_id", f"validate_{dataset}"), **kwargs)
        self.dataset, self.logical_date = dataset, logical_date
        self.paths = (datasets_path, rules_path, lineage_path)
        self.fail_on_critical = fail_on_critical

    def execute(self, context):
        store = connect_store(os.getenv("SENTINEL_METADATA_URL", "sqlite:///sentinel_metadata.db"))
        try:
            cfg = load_config(*self.paths)
            report = SentinelEngine(cfg, store).run_dataset(self.dataset, logical_date=self.logical_date)
            self.log.info("\n%s", console_summary(report))
            AlertManager.from_config(cfg.alerting, store).process(report)
            bucket = os.getenv("SENTINEL_S3_BUCKET")
            if bucket:
                S3ReportStore(bucket).put(report)
            context["ti"].xcom_push(key="quality", value={"score": report.quality_score, "status": report.status})
            if report.critical_failures and self.fail_on_critical:
                raise AirflowException(
                    f"{self.dataset}: {len(report.critical_failures)} critical data quality failure(s): "
                    + "; ".join(r.name for r in report.critical_failures))
            return report.quality_score
        finally:
            store.close()
