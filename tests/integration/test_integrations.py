import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import boto3
import pandas as pd
import pytest

from sentinel.core.models import Status
from sentinel.integrations.dbt.results_parser import ingest_into_store, parse_run_results
from sentinel.metrics.prometheus_exporter import render_metrics
from sentinel.observability.pipeline_monitor import pipeline_summary, silent_failures

FIX = Path(__file__).parent.parent / "fixtures"


def report(make_engine, now, dup=True):
    df = pd.DataFrame({"a": [1, 1] if dup else [1, 2]})
    return make_engine({"orders": ({"validations": [{"type": "unique", "column": "a"}]}, df)}).run_dataset(
        "orders", "2026-12-05", now=now)


# ---- dbt -------------------------------------------------------------------------------------
def test_dbt_results_parsed_and_ingested(store):
    results = parse_run_results(FIX / "run_results.json", FIX / "manifest.json")
    assert len(results) == 3                                 # the model run row is not a test
    by = {r.name: r for r in results}
    assert by["dbt:not_null_stg_orders_order_id"].status == Status.PASSED
    assert by["dbt:unique_stg_orders_order_id"].status == Status.FAILED and by["dbt:unique_stg_orders_order_id"].failed_rows == 220
    assert by["dbt:accepted_values_stg_payments_payment_type"].severity.value == "warning"   # dbt "warn"
    reps = ingest_into_store(store, results, "2026-12-05")
    assert {r.dataset for r in reps} == {"dbt:stg_orders", "dbt:stg_payments"}
    assert {r["dataset"] for r in store.latest_runs()} == {"dbt:stg_orders", "dbt:stg_payments"}


def test_dbt_without_manifest_falls_back_to_model_column_label():
    names = {r.dataset for r in parse_run_results(FIX / "run_results.json")}
    assert "stg_orders_order_id" in names


# ---- AWS (moto) ------------------------------------------------------------------------------
@pytest.mark.aws
def test_s3_archive_cloudwatch_and_sns_with_moto(make_engine, now):
    from moto import mock_aws

    from sentinel.alerting.alert_manager import build_alert
    from sentinel.alerting.sns_alert import SNSChannel
    from sentinel.core.models import Severity
    from sentinel.integrations.aws.s3_store import CloudWatchPublisher, S3ReportStore

    with mock_aws():
        rep = report(make_engine, now)
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="sentinel-test")
        store = S3ReportStore("sentinel-test", client=s3)
        uri = store.put(rep)
        assert uri.endswith(f"dataset=orders/dt=2026-12-05/{rep.run_id}.json")
        store.put(rep)                                                         # retry overwrites
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket="sentinel-test")["Contents"]]
        assert len(keys) == 1
        assert store.get("orders", "2026-12-05", rep.run_id)["status"] == "critical"

        cw = boto3.client("cloudwatch", region_name="us-east-1")
        assert CloudWatchPublisher(client=cw).publish(rep) == 4
        names = {m["MetricName"] for m in cw.list_metrics(Namespace="Sentinel")["Metrics"]}
        assert {"QualityScore", "CriticalFailures"} <= names

        sns = boto3.client("sns", region_name="us-east-1")
        sqs = boto3.client("sqs", region_name="us-east-1")
        arn = sns.create_topic(Name="alerts")["TopicArn"]
        q = sqs.create_queue(QueueName="q")["QueueUrl"]
        sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=sqs.get_queue_attributes(
            QueueUrl=q, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"])
        SNSChannel(arn, client=sns).send(build_alert(rep, Severity.WARNING))
        msgs = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=1)["Messages"]
        assert "orders" in json.loads(msgs[0]["Body"])["Message"]


# ---- Airflow callbacks + silent failure detection --------------------------------------------
def make_ctx(task_id, state_try=1, run_id="scheduled__2026-12-05T00:00:00+00:00", exc=None):
    start = datetime(2026, 12, 5, 1, 0, tzinfo=timezone.utc)
    ti = SimpleNamespace(dag_id="daily_load", task_id=task_id, try_number=state_try,
                         start_date=start, end_date=start + timedelta(seconds=42))
    return {"task_instance": ti, "run_id": run_id, "exception": exc}


def test_callbacks_record_pipeline_runs_and_detect_silent_failure(store, make_engine, now):
    from sentinel.integrations.airflow import callbacks as cb

    class NoClose:               # callbacks close their store; keep the shared in-memory one open
        def __init__(self, s): self._s = s
        def __getattr__(self, k): return getattr(self._s, k)
        def close(self): pass

    factory = lambda: NoClose(store)
    cb._record(make_ctx("orders"), "success", factory)                                   # DAG says green
    cb._record(make_ctx("payments", 1, exc=RuntimeError("boom")), "failed", factory)
    cb._record(make_ctx("payments", 2), "success", factory)
    summary = pipeline_summary(store)["daily_load"]
    assert summary["attempts"] == 3 and summary["failures"] == 1 and summary["retries"] == 1
    assert summary["avg_duration_seconds"] == 42.0

    assert silent_failures(store) == []                                                   # no bad data yet
    report(make_engine, now)                                                              # orders is critical
    sf = silent_failures(store)
    assert len(sf) == 1 and sf[0]["task_id"] == "orders" and sf[0]["dag_id"] == "daily_load"


# ---- Prometheus ------------------------------------------------------------------------------
def test_prometheus_exposition(store, make_engine, now):
    report(make_engine, now)
    text = render_metrics(store)
    assert '# TYPE sentinel_dataset_quality_score gauge' in text
    assert 'sentinel_dataset_quality_score{dataset="orders"} 0.0' in text
    assert 'sentinel_dataset_healthy{dataset="orders"} 0' in text
    assert 'sentinel_checks{dataset="orders",status="failed",severity="critical"} 1' in text
    for line in text.strip().splitlines():                       # every sample line must be "name{...} number"
        if not line.startswith("#"):
            float(line.rsplit(" ", 1)[1])


def test_prometheus_http_endpoint(store, make_engine, now, tmp_path):
    import threading
    import urllib.request
    from http.server import HTTPServer

    from sentinel.metrics import prometheus_exporter as pe

    report(make_engine, now)
    holder = {}
    class S(HTTPServer): pass
    orig = pe.HTTPServer
    def fake(addr, handler):
        srv = orig(("127.0.0.1", 0), handler)
        holder["srv"] = srv
        return srv
    pe.HTTPServer = fake
    class NoClose:
        def __getattr__(self, k): return getattr(store, k)
        def close(self): pass
    t = threading.Thread(target=pe.serve, args=(lambda: NoClose(), 0), daemon=True)
    t.start()
    while "srv" not in holder:
        pass
    port = holder["srv"].server_address[1]
    body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics").read().decode()
    assert "sentinel_dataset_records" in body
    holder["srv"].shutdown()
    pe.HTTPServer = orig


# ---- Great Expectations ----------------------------------------------------------------------
@pytest.mark.ge
def test_great_expectations_adapter():
    from sentinel.core.config import DatasetConfig
    from sentinel.integrations.great_expectations.ge_adapter import run_ge_validations

    df = pd.DataFrame({"id": [1, 2, 2], "amt": [5, -1, 3]})
    cfg = DatasetConfig(name="t", schema={"required_columns": ["id", "amt"]},
                        validations=[{"type": "unique", "column": "id"}, {"type": "positive", "column": "amt"}])
    res = {r.name: r for r in run_ge_validations(df, cfg)}
    assert res["ge:required_columns"].passed
    assert res["ge:unique:id"].status == Status.FAILED and res["ge:positive:amt"].failed_rows == 1


# ---- PySpark ---------------------------------------------------------------------------------
@pytest.mark.spark
def test_spark_engine_matches_pandas_engine(tmp_path, now):
    pytest.importorskip("pyspark")
    from sentinel.core.config import DatasetConfig, SentinelConfig
    from sentinel.core.engine import SentinelEngine
    from sentinel.storage.store import connect_store

    df = pd.DataFrame({"order_id": [1, 2, 2, 4, 5], "amount": [10.0, -1.0, 5.0, 7.0, None],
                       "status": ["a", "a", "b", "zzz", "a"], "updated_at": ["2026-12-05 11:50:00"] * 5})
    df.to_csv(tmp_path / "o.csv", index=False)
    validations = [{"type": "unique", "column": "order_id"}, {"type": "not_null", "column": "amount"},
                   {"type": "positive", "column": "amount"}, {"type": "accepted_values", "column": "status", "values": ["a", "b"]},
                   {"type": "volume_anomaly", "minimum_records": 3}]
    freshness = {"timestamp_column": "updated_at", "maximum_delay_minutes": 30}
    out = {}
    for engine in ("pandas", "spark"):
        cfg = SentinelConfig(datasets={"o": DatasetConfig(name="o", source="csv", path=str(tmp_path / "o.csv"),
                                                         engine=engine, validations=validations, freshness=freshness)})
        rep = SentinelEngine(cfg, connect_store("sqlite:///:memory:")).run_dataset("o", "2026-12-05", now=now)
        out[engine] = {r.name: (r.status, r.failed_rows) for r in rep.results if r.name != "volume_anomaly"}
    assert out["spark"] == out["pandas"]
