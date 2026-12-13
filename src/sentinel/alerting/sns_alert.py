"""Alert channels. SNS/webhook are optional; console and JSONL file work offline."""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

log = logging.getLogger("sentinel.alerts")


@dataclass
class Alert:
    dataset: str
    severity: str
    subject: str
    body: str
    run_id: str
    payload: dict


class Channel(Protocol):
    name: str

    def send(self, alert: Alert) -> None: ...


class ConsoleChannel:
    name = "console"

    def send(self, alert: Alert) -> None:
        print(f"\n[ALERT:{alert.severity.upper()}] {alert.subject}\n{alert.body}\n")


class FileChannel:
    """Append-only JSONL: easy to tail, ship to a log platform, or assert on in tests."""
    name = "file"

    def __init__(self, path: str = "reports/alerts.jsonl") -> None:
        self.path = Path(path)

    def send(self, alert: Alert) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a") as fh:
            fh.write(json.dumps({"subject": alert.subject, "severity": alert.severity, "dataset": alert.dataset,
                                 "run_id": alert.run_id, "body": alert.body, "payload": alert.payload}, default=str) + "\n")


class SNSChannel:
    """AWS SNS publisher. Set ``endpoint_url`` (or AWS_ENDPOINT_URL) to target LocalStack."""
    name = "sns"

    def __init__(self, topic_arn: str, region: str | None = None, endpoint_url: str | None = None, client=None) -> None:
        self.topic_arn = topic_arn
        if client is None:
            import boto3  # lazy

            client = boto3.client("sns", region_name=region or os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
                                  endpoint_url=endpoint_url or os.getenv("AWS_ENDPOINT_URL") or None)
        self.client = client

    def send(self, alert: Alert) -> None:
        self.client.publish(
            TopicArn=self.topic_arn, Subject=alert.subject[:100], Message=alert.body,
            MessageAttributes={"severity": {"DataType": "String", "StringValue": alert.severity},
                               "dataset": {"DataType": "String", "StringValue": alert.dataset}},
        )


class WebhookChannel:
    """Generic JSON webhook (Slack-compatible: posts {"text": ...})."""
    name = "webhook"

    def __init__(self, url: str, timeout: float = 5.0) -> None:
        self.url, self.timeout = url, timeout

    def send(self, alert: Alert) -> None:
        data = json.dumps({"text": f"*{alert.subject}*\n{alert.body}"}).encode()
        req = urllib.request.Request(self.url, data=data, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=self.timeout).read()  # noqa: S310 (operator-supplied URL)
