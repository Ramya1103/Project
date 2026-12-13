"""Severity-based routing, de-duplication and lineage-aware alert messages."""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from sentinel.alerting.sns_alert import Alert, Channel, ConsoleChannel, FileChannel, SNSChannel, WebhookChannel
from sentinel.core.models import DatasetReport, Severity

log = logging.getLogger("sentinel.alerts")


def build_alert(report: DatasetReport, min_severity: Severity) -> Alert | None:
    problems = [r for r in report.failed if r.severity.rank >= min_severity.rank]
    if not problems:
        return None
    top = max(problems, key=lambda r: r.severity.rank).severity
    lines = [f"Dataset: {report.dataset}   logical date: {report.logical_date}   quality score: {report.quality_score}"]
    for r in sorted(problems, key=lambda r: -r.severity.rank):
        lines.append(f"  [{r.severity.value.upper():8}] {r.name}: {r.message}")
    if report.downstream:
        lines.append(f"Downstream assets at risk: {', '.join(report.downstream)}")
    lines.append(f"Run id: {report.run_id}")
    return Alert(
        dataset=report.dataset, severity=top.value, run_id=report.run_id,
        subject=f"[Sentinel][{top.value.upper()}] {report.dataset}: {len(problems)} check(s) failed",
        body="\n".join(lines),
        payload={"failed": [r.name for r in problems], "score": report.quality_score, "downstream": report.downstream},
    )


class AlertManager:
    """Routes alerts to channels per severity and suppresses repeats inside a cooldown window.

    The dedupe key is dataset + the set of failing checks, so a *new* failure on a dataset that is
    already alerting still gets through, while the same failure re-detected every 10 minutes does not.
    """

    def __init__(self, channels: dict[str, Channel], routing: dict[str, list[str]] | None = None,
                 store=None, cooldown_minutes: int = 60, min_severity: str = "warning") -> None:
        self.channels = channels
        self.routing = routing or {"critical": list(channels), "warning": list(channels), "info": []}
        self.store = store
        self.cooldown = timedelta(minutes=cooldown_minutes)
        self.min_severity = Severity.parse(min_severity)

    @classmethod
    def from_config(cls, alerting_cfg: dict, store=None) -> "AlertManager":
        channels: dict[str, Channel] = {"console": ConsoleChannel()}
        cfg = alerting_cfg or {}
        if cfg.get("file", {}).get("enabled", True):
            channels["file"] = FileChannel(cfg.get("file", {}).get("path", "reports/alerts.jsonl"))
        sns = cfg.get("sns", {})
        if sns.get("enabled") and sns.get("topic_arn"):
            channels["sns"] = SNSChannel(sns["topic_arn"], sns.get("region"), sns.get("endpoint_url") or None)
        hook = cfg.get("webhook", {})
        if hook.get("enabled") and hook.get("url"):
            channels["webhook"] = WebhookChannel(hook["url"])
        routing = cfg.get("routing") or None
        if routing:
            routing = {k: [c for c in v if c in channels] for k, v in routing.items()}
        return cls(channels, routing, store, int(cfg.get("cooldown_minutes", 60)), cfg.get("min_severity", "warning"))

    def _key(self, report: DatasetReport, alert: Alert) -> str:
        return f"{report.dataset}|{alert.severity}|{','.join(sorted(alert.payload['failed']))}"

    def process(self, report: DatasetReport, now: datetime | None = None) -> Alert | None:
        alert = build_alert(report, self.min_severity)
        if alert is None:
            return None
        now = now or datetime.now(timezone.utc).replace(tzinfo=None)
        key = self._key(report, alert)
        if self.store is not None:
            prev = self.store.get_alert(key)
            if prev:
                if prev["last_run_id"] == report.run_id:
                    log.info("alert for run %s already sent (retry) - suppressed", report.run_id)
                    return None
                if now - datetime.fromisoformat(prev["last_sent_at"]) < self.cooldown:
                    log.info("alert %s in cooldown - suppressed", key)
                    return None
        for ch_name in self.routing.get(alert.severity, []):
            ch = self.channels.get(ch_name)
            if ch is None:
                continue
            try:
                ch.send(alert)
            except Exception:  # a broken channel must not break the pipeline or other channels
                log.exception("alert channel %s failed", ch_name)
        if self.store is not None:
            self.store.mark_alert(key, report.dataset, alert.severity, report.run_id, sent_at=now)
        return alert
