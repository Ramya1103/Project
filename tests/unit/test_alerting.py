from datetime import datetime, timedelta

import pandas as pd

from sentinel.alerting.alert_manager import AlertManager, build_alert
from sentinel.alerting.sns_alert import SNSChannel
from sentinel.core.models import Severity


class Capture:
    name = "capture"
    def __init__(self): self.sent = []
    def send(self, alert): self.sent.append(alert)


def failing_report(make_engine, now, values=(1, 1)):
    eng = make_engine({"t": ({"validations": [{"type": "unique", "column": "a"}]}, pd.DataFrame({"a": list(values)}))},
                      lineage={"t": ["dash"]})
    return eng.run_dataset("t", "2026-12-05", now=now)


def test_alert_contains_failures_and_downstream(make_engine, now):
    alert = build_alert(failing_report(make_engine, now), Severity.WARNING)
    assert alert.severity == "critical" and "Downstream assets at risk: dash" in alert.body


def test_healthy_report_sends_nothing(make_engine, store, now):
    ch = Capture()
    mgr = AlertManager({"capture": ch}, store=store)
    assert mgr.process(failing_report(make_engine, now, (1, 2))) is None and not ch.sent


def test_cooldown_dedupes_but_new_day_after_cooldown_alerts(make_engine, store, now):
    ch = Capture()
    mgr = AlertManager({"capture": ch}, store=store, cooldown_minutes=60)
    rep = failing_report(make_engine, now)
    t0 = datetime(2026, 12, 5, 12, 0)
    assert mgr.process(rep, now=t0)
    rep2 = failing_report(make_engine, now)
    rep2.run_id = "another-run"
    assert mgr.process(rep2, now=t0 + timedelta(minutes=10)) is None        # inside cooldown
    assert mgr.process(rep2, now=t0 + timedelta(minutes=90))                # cooldown over
    assert len(ch.sent) == 2


def test_retry_of_same_run_does_not_realert(make_engine, store, now):
    ch = Capture()
    mgr = AlertManager({"capture": ch}, store=store, cooldown_minutes=0)
    rep = failing_report(make_engine, now)
    mgr.process(rep)
    assert mgr.process(rep) is None and len(ch.sent) == 1


def test_broken_channel_does_not_block_others(make_engine, store, now):
    class Broken:
        name = "broken"
        def send(self, alert): raise RuntimeError("smtp down")
    ok = Capture()
    mgr = AlertManager({"broken": Broken(), "ok": ok}, routing={"critical": ["broken", "ok"], "warning": []}, store=store)
    assert mgr.process(failing_report(make_engine, now)) and len(ok.sent) == 1


def test_severity_routing(make_engine, store, now):
    a, b = Capture(), Capture()
    mgr = AlertManager({"a": a, "b": b}, routing={"critical": ["a"], "warning": ["b"]}, store=store)
    mgr.process(failing_report(make_engine, now))
    assert len(a.sent) == 1 and not b.sent


def test_sns_channel_publishes_with_attributes(make_engine, now):
    class FakeSNS:
        calls = []
        def publish(self, **kw): self.calls.append(kw)
    fake = FakeSNS()
    SNSChannel("arn:aws:sns:us-east-1:1:t", client=fake).send(build_alert(failing_report(make_engine, now), Severity.INFO))
    assert fake.calls[0]["MessageAttributes"]["severity"]["StringValue"] == "critical"
    assert fake.calls[0]["Subject"].startswith("[Sentinel]")
