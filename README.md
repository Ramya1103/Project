# SENTINEL — Enterprise Data Quality & Observability Platform

*Monitor. Validate. Detect. Recover.*

Sentinel monitors **data health, not just pipeline execution**. An Airflow DAG can finish green while the
payments table holds 6M of an expected 10M rows. Sentinel validates the data itself, compares it against
historical baselines, scores it, alerts on it, and shows which downstream assets are at risk.

```mermaid
flowchart LR
  SRC[Source systems] --> PIPE[Pipelines / Airflow]
  PIPE --> DATA[(S3 / Postgres / Snowflake)]
  DATA --> ENG[Sentinel engine<br/>config-driven checks]
  CFG[datasets.yaml · rules.yaml · lineage.yaml] --> ENG
  DBT[dbt tests] --> ING[dbt ingest]
  ENG --> STORE[(Metadata store<br/>SQLite / PostgreSQL)]
  ING --> STORE
  AF[Airflow callbacks] --> STORE
  STORE --> PROM[Prometheus exporter] --> GRAF[Grafana]
  ENG --> ALERT[AlertManager<br/>routing · dedupe · lineage]
  ALERT --> SNS[AWS SNS] & WH[Webhook] & FILE[JSONL]
  ENG --> S3[(S3 report archive)]
  ENG --> CW[CloudWatch metrics] 
```

## Quick start (no Docker, no cloud, ~10 seconds)

```bash
pip install -e ".[dev]"
sentinel demo --workdir demo_run --html     # 10 healthy days build baselines, then a corrupted day
open demo_run/reports/latest.html
pytest                                       # 60 tests
```

The demo injects: duplicate order IDs, null customer IDs, negative amounts, orphan foreign keys, a 45% volume drop,
2-hour-stale data and invalid payment types — and asserts Sentinel reports the **exact** injected counts with no
false positives on the 10 clean days.

Run against your own sample files:

```bash
make data            # or: make bad-data
sentinel run --fail-on-critical      # exit code 2 if a critical check fails (use as a CI/CD gate)
sentinel status
```

## What it checks

| Type | Dimension | Notes |
|---|---|---|
| `schema` | schema | required columns, declared types, **drift vs a pinned baseline** (`sentinel schema-accept`) |
| `freshness` | timeliness | newest record vs SLA minutes |
| `not_null`, `unique` (composite ok) | completeness / uniqueness | `threshold_percent` tolerance |
| `positive`, `range`, `accepted_values`, `regex`, `expression` | validity | business rules as pandas expressions |
| `referential` | consistency | cross-dataset orphan keys (int/float/str-safe) |
| `volume_anomaly` | volume | floor + % deviation from median baseline, optional weekday seasonality |
| `metric_anomaly` | distribution | robust (median/MAD) z-score on mean/sum/null-rate/distinct |
| `distribution_drift` | distribution | Population Stability Index vs previous run |

Add a check with `@register_check("my_check")` — no engine changes. List them: `sentinel list-checks`.

## Config-driven

```yaml
datasets:
  - name: orders
    source: csv                      # csv | parquet | sqlite | postgres | snowflake
    path: sample_data/orders.csv
    freshness: {timestamp_column: updated_at, maximum_delay_minutes: 30}
    schema: {required_columns: [order_id, customer_id, order_amount]}
    validations:
      - {type: not_null, column: order_id}
      - {type: unique, column: order_id}
      - {type: volume_anomaly, minimum_records: 1000, maximum_deviation_percent: 40}
```

## Design decisions worth knowing

* **Idempotent runs.** `run_id = hash(dataset, logical_date)`; every write is a keyed upsert and baselines only read
  history *before* the logical date, so an Airflow retry neither duplicates rows nor changes its own verdict.
* **A broken rule never hides other findings.** Check exceptions become `ERROR` results; an unreachable source is a
  critical finding rather than a crash.
* **Robust baselines.** Median/MAD instead of mean/std so one bad day doesn't poison the reference.
* **Alert hygiene.** Severity routing, cooldown de-duplication keyed on (dataset, failing checks), retry suppression,
  and a failing channel can't block others. Alerts list downstream assets from `lineage.yaml`.
* **Silent-failure detection.** `silent_failures()` joins Airflow task outcomes with quality outcomes to find
  "DAG succeeded, data critical" — exported as `sentinel_silent_failures`.
* **Quality scorecard.** Severity-weighted score (critical 5 / warning 2 / info 1) overall and per dimension.

## Project layout

```
src/sentinel/
  core/            engine, config, models, registry, connectors, lineage
  validation/      schema, null/validity, duplicate, integrity (referential)
  observability/   freshness, volume, anomaly (robust-z, PSI), pipeline_monitor
  alerting/        alert_manager (routing, dedupe) + channels (console, file, SNS, webhook)
  metrics/         prometheus_exporter (text exposition + HTTP server)
  storage/         metadata store (SQLite / PostgreSQL)
  reporting/       console, JSON, HTML reports
  integrations/    airflow (operator, callbacks) · dbt · spark · aws (S3, CloudWatch) · snowflake · great_expectations
airflow/dags/      sentinel_monitoring + quality-gate example DAGs
dbt/               sample project with schema + singular tests
config/            datasets.yaml · rules.yaml · lineage.yaml
infrastructure/    docker/ (images) · terraform/ (S3, SNS, IAM, CloudWatch alarm)
monitoring/        prometheus.yml, alert rules, Grafana dashboard (provisioned)
tests/             unit + integration (60 tests)
docs/              architecture, datasets, interview material
```

## Full local stack

```bash
cp .env.example .env
docker compose up -d --build     # Postgres, LocalStack (S3/SNS/CloudWatch), Airflow, Prometheus, Grafana, exporter
# Airflow http://localhost:8080 · Prometheus :9090 · Grafana :3000 (admin/admin) · metrics :9108/metrics
```

## Verification status (be honest about what has been run)

| Area | Status |
|---|---|
| Core engine, all validators, store, alerting, CLI, Prometheus text + HTTP, demo | **Tested** (pytest, 60 tests) |
| Great Expectations adapter (GX 1.x) | **Tested** against the real library |
| PySpark engine | **Tested** locally; results match the pandas engine on the test fixture |
| S3 / CloudWatch / SNS | **Tested against moto** (mocked AWS), not real AWS |
| Airflow callbacks + silent-failure join | **Tested** with fake task contexts |
| dbt result parser | **Tested** against a hand-written `run_results.json` (real dbt not run) |
| `docker-compose.yml` | Syntax validated with `docker compose config`; **stack not started** |
| Airflow DAG / operator | Compiles; **not executed in a real Airflow** |
| dbt project, Terraform, Grafana dashboard | Written, YAML/JSON-parsed only; **not applied/rendered** |
| PostgreSQL metadata store, Snowflake connector | Code complete, **not run against live servers** |

Treat the untested rows as a starting point and run them in your environment before claiming them on a résumé.

## Performance note

On a 2-vCPU sandbox with 1M synthetic orders and 7 checks, the pandas engine took ~1 s (including CSV read) while
local-mode Spark took ~14 s because JVM start-up and shuffles dominate at this size. Spark pays off when data no longer fits
in memory or already lives in a cluster. Reproduce with `python scripts/benchmark.py`.

## Known limitations / roadmap

* Pandas engine loads the dataset into memory; use `engine: spark` (subset of checks) beyond that.
* Spark engine supports: not_null, unique, positive, range, accepted_values, freshness, volume_anomaly.
* Volume baseline records anomalous days too (median keeps it robust); an explicit "accept new normal" command is a next step.
* No UI beyond Grafana/HTML report; OpenLineage ingestion and auto-profiling are natural extensions.
