"""AWS integrations: S3 report archive and CloudWatch custom metrics.

All clients honour AWS_ENDPOINT_URL so the same code runs against LocalStack or real AWS.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone

from sentinel.core.models import DatasetReport


def _client(service: str, client=None, region: str | None = None, endpoint_url: str | None = None):
    if client is not None:
        return client
    import boto3  # lazy

    return boto3.client(service, region_name=region or os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
                        endpoint_url=endpoint_url or os.getenv("AWS_ENDPOINT_URL") or None)


class S3ReportStore:
    """Archives each report as ``s3://bucket/prefix/dataset=<d>/dt=<logical_date>/<run_id>.json``
    (Hive-style partitions, so Athena/Snowflake external tables can query history directly)."""

    def __init__(self, bucket: str, prefix: str = "sentinel/reports", client=None, **kw) -> None:
        self.bucket, self.prefix = bucket, prefix.strip("/")
        self.client = _client("s3", client, **kw)

    def key_for(self, report: DatasetReport) -> str:
        return f"{self.prefix}/dataset={report.dataset}/dt={report.logical_date}/{report.run_id}.json"

    def put(self, report: DatasetReport) -> str:
        key = self.key_for(report)  # deterministic key => retries overwrite instead of duplicating
        self.client.put_object(Bucket=self.bucket, Key=key, Body=report.to_json().encode(),
                               ContentType="application/json")
        return f"s3://{self.bucket}/{key}"

    def get(self, dataset: str, logical_date: str, run_id: str) -> dict:
        key = f"{self.prefix}/dataset={dataset}/dt={logical_date}/{run_id}.json"
        return json.loads(self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read())


class CloudWatchPublisher:
    def __init__(self, namespace: str = "Sentinel", client=None, **kw) -> None:
        self.namespace = namespace
        self.client = _client("cloudwatch", client, **kw)

    def publish(self, report: DatasetReport) -> int:
        dims = [{"Name": "Dataset", "Value": report.dataset}]
        ts = datetime.now(timezone.utc)
        data = [
            {"MetricName": "QualityScore", "Dimensions": dims, "Value": report.quality_score, "Unit": "None", "Timestamp": ts},
            {"MetricName": "FailedChecks", "Dimensions": dims, "Value": len(report.failed), "Unit": "Count", "Timestamp": ts},
            {"MetricName": "CriticalFailures", "Dimensions": dims, "Value": len(report.critical_failures), "Unit": "Count", "Timestamp": ts},
            {"MetricName": "RecordsProcessed", "Dimensions": dims, "Value": report.records, "Unit": "Count", "Timestamp": ts},
        ]
        self.client.put_metric_data(Namespace=self.namespace, MetricData=data)
        return len(data)
