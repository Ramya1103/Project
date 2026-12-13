---
title: "Sentinel — Presenting the Project to an Interviewer"
subtitle: "Talk track, demo script, slide outline and honest-claims guide"
---

# 1. How to use this document

This is your script for presenting **Sentinel**, an enterprise data quality and observability framework. It gives you a 30-second pitch, a 2-minute pitch, a 10-minute walkthrough, a live-demo script with the real numbers the demo produces, a slide outline, and — importantly — a section on what you can and cannot claim. Interviewers probe the edges of a portfolio project; being precise about what you built, tested and have not run will earn more trust than overclaiming.

> **Before the interview:** run `pip install -e ".[dev]"`, `pytest`, and `sentinel demo --workdir demo_run --html` yourself. You should be able to explain every file you show. If you did not write a part, read it until you can.

# 2. The pitch

## 30 seconds

"Most pipeline monitoring tells you whether a job *ran*. It doesn't tell you whether the data is *right*. I built Sentinel, a config-driven data quality and observability framework that validates datasets against rules and historical baselines, scores their health, alerts with downstream impact, and exports metrics to Prometheus and Grafana. The motivating case: a DAG finishes green but only 6 of 10 million payment rows arrived. Sentinel catches that, and detects 'silent failures' by joining orchestrator success with data-quality failure."

## 2 minutes

1. **Problem.** Green DAG, wrong data. Dashboards show incorrect revenue because nothing validated the content.
2. **Approach.** A Python framework where rules live in YAML (`datasets.yaml`), not code. Each rule is a registered check returning a structured result: status, severity, quality dimension, observed vs expected, failed rows and a sample.
3. **Observability, not just validation.** Freshness against SLA, volume anomalies against a median baseline, robust z-score on metrics, PSI for distribution drift, schema drift against a pinned baseline.
4. **Operating it.** Results go to a metadata store (SQLite locally, PostgreSQL in compose). Alerts are severity-routed, de-duplicated, and list downstream assets from a lineage file. Airflow runs it; dbt test results are ingested; a Prometheus exporter feeds Grafana; reports can be archived to S3 and metrics sent to CloudWatch.
5. **Engineering quality.** Idempotent runs so retries are safe, 60 automated tests, CI, and an end-to-end demo that injects known defects and asserts the exact counts are detected with no false positives on clean days.

## 10 minutes (suggested timing)

| Min | Section |
|---|---|
| 0–1 | Problem and motivating story |
| 1–3 | Architecture walk-through |
| 3–7 | **Live demo** (see section 4) |
| 7–9 | Three design decisions and trade-offs |
| 9–10 | Limitations, what is verified, what you would do next |

# 3. Architecture talking points

```
Source data ─► Sentinel engine ─► Metadata store ─► Prometheus exporter ─► Grafana
                 ▲   │                 ▲
 YAML config ────┘   ├─► AlertManager ─► SNS / webhook / JSONL (lineage-aware)
 lineage.yaml        ├─► S3 report archive, CloudWatch metrics
 Airflow callbacks ──┘   dbt test results ingested as checks
```

**Say it like this:**

* **Core engine** (`core/engine.py`): loads a dataset through a connector, builds check specs from config, runs each through a registry, scores, persists, finds downstream impact.
* **Registry pattern** (`core/registry.py`): adding a check is one decorated function. This is the reusable-framework point.
* **Checks** are grouped as validation (null, duplicate, integrity, schema) and observability (freshness, volume, anomaly).
* **Store**: seven tables (runs, check results, metrics, schema snapshots, profiles, alerts, pipeline runs). SQL is the portable subset of SQLite and PostgreSQL.
* **Integrations** are optional and lazily imported, so the core runs with only pandas, numpy and PyYAML.

# 4. Live demo script (about 4 minutes)

**Command:** `sentinel demo --workdir demo_run --html`

**What happens:** ten simulated healthy days (each about 20,000 orders, ±3%) build baselines. Then an eleventh day is generated with defects deliberately injected.

**Injected on the bad day** (the generator reports these counts):

| Defect | Injected |
|---|---|
| Duplicate order IDs | 220 |
| Null customer IDs | 168 (one was overwritten by an orphan injection, so 167 remain) |
| Negative amounts | 56 |
| Orphan customer IDs | 112 |
| Volume drop | 20,000 → 11,220 rows (about −44%) |
| Stale data | newest record 122 minutes old |
| Invalid payment types | 112 |

**What Sentinel reported for `orders`** (score 32.56 / 100, status critical):

* `unique:order_id` — 220 duplicates (critical)
* `not_null:customer_id` — 167 nulls (critical)
* `positive:order_amount` — 56 invalid (critical)
* `referential:customer_id` — 112 orphans (critical)
* `volume_anomaly` — −43.9% vs baseline 20,000, limit ±40% (critical)
* `freshness` — 122 min vs 30 min SLA (warning)
* `metric_anomaly:order_amount` — mean shift, robust z = −6.1 (warning)

`payments` scored 62.5 (volume anomaly, freshness, 112 invalid payment types). `customers` stayed 100 and healthy. The alert for `orders` includes "Downstream assets at risk: fct_revenue, revenue_dashboard".

**Talking points while it runs**

1. "Notice the referential count is exactly 112 — the number I injected. I had a bug here earlier: nulls turn an integer key into float, so 123 and 123.0 didn't match and everything looked orphaned. The demo exposed it, which is why I keep an end-to-end test with exact counts."
2. "The `customers` dataset stays healthy — the test suite also runs 15 clean days and asserts zero failures, so I know the thresholds don't cry wolf."
3. Open `demo_run/reports/latest.html`, then show `demo_run/reports/alerts.jsonl`.
4. Optionally show Grafana (`docker compose up`) — **only if you have actually started the stack**. It has not been started in the original build environment.

# 5. Design decisions and trade-offs (your "senior" content)

1. **Config-driven rules.** Analysts can add a check without a code change. Trade-off: YAML is less expressive, so I added an `expression` rule for business logic and a registry for new check types.
2. **Median/MAD instead of mean/std.** One catastrophic day shouldn't move the baseline. A test shows a history with one 10,000 outlier still yields |z| < 1 for a normal value. Trade-off: MAD can be zero for flat history, which I handle explicitly.
3. **Idempotency by construction.** `run_id` derives from dataset and logical date; every write is a keyed upsert; baselines only read data before the logical date. A retry gives the same verdict and alert behaviour. Trade-off: re-running with corrected data for the same date overwrites history by design.
4. **Failure isolation.** A broken rule becomes an ERROR result rather than hiding the rest. An unreachable source is itself a critical finding.
5. **Alert hygiene.** Severity routing, cooldown de-duplication on (dataset, failing set), same-run retry suppression, and one failing channel cannot block the others.
6. **Schema drift is never silently accepted.** The first schema is pinned; later changes are classified as breaking (removed column, non-widening type change) or compatible (new column, int→float); accepting a change is an explicit command.
7. **Pandas first, Spark when needed.** On 1M rows in a 2-vCPU sandbox, pandas finished in about 1 second and local Spark in about 14 seconds because startup and shuffles dominate at that size. I implemented a Spark path for a subset of checks to show the pattern, and I would only use it when data outgrows memory or already lives on a cluster.

# 6. Evidence you can show

| Claim | Evidence |
|---|---|
| Detects injected defects exactly | `tests/integration/test_demo_end_to_end.py` asserts 112 / 56 / 220 counts |
| No false positives on clean data | Same file, 15 clean days, zero failed checks |
| Retries are safe | `test_rerun_same_logical_date_is_idempotent`, `test_retry_of_same_run_does_not_realert` |
| Schema drift handled | `tests/unit/test_schema.py` |
| Robust statistics | `tests/unit/test_observability.py` |
| AWS integration | moto-mocked S3, CloudWatch, SNS→SQS round trip |
| Spark parity | test asserts Spark and pandas engines give the same results on a fixture |
| Great Expectations | adapter tested against GX 1.x |

# 7. Slide outline (10 slides)

1. **Title** — Sentinel: monitor data health, not just pipeline execution.
2. **The problem** — green DAG, 6M of 10M rows, wrong revenue dashboard.
3. **Solution overview** — validate + observe + score + alert + show.
4. **Architecture diagram** — the flow in section 3.
5. **Config-driven rules** — show the YAML and the registry decorator side by side.
6. **Observability techniques** — freshness SLA, volume baseline, robust z, PSI, schema drift.
7. **Demo results** — table from section 4.
8. **Reliability engineering** — idempotency, failure isolation, alert dedupe, silent-failure detection.
9. **Integrations and operations** — Airflow, dbt, Prometheus/Grafana, S3/CloudWatch/SNS, CI.
10. **Honest status and next steps** — verification table and roadmap.

# 8. What you can and cannot claim

This matters. The following is the state when the project was generated and tested:

| Area | Status | How to phrase it |
|---|---|---|
| Engine, validators, store, alerting, CLI, Prometheus output, demo | Tested with 60 passing tests | "Built and tested" |
| Great Expectations adapter | Tested with the real GX 1.x library | "Integrated" |
| PySpark checks | Tested locally; parity with pandas on a fixture | "Implemented a Spark path for a subset of checks" |
| S3 / CloudWatch / SNS | Tested only against moto mocks | "Integrated and tested against mocked AWS" — not "deployed on AWS" unless you do it |
| Airflow callbacks | Tested with fake contexts | |
| Airflow DAG and operator | Compiled, **never run in real Airflow** | Run it first, or say "written, not yet run" |
| dbt project and parser | Parser tested on a hand-written result file; dbt itself never run | Run `dbt test` before claiming it |
| Docker Compose stack | Config validated; **never started** | Start it and fix whatever breaks |
| Terraform, Grafana dashboard | Written only; Terraform not even validated | Run `terraform validate` / import the dashboard |
| PostgreSQL store, Snowflake connector | Code complete; never run against live servers | Run against local Postgres at minimum |
| Real datasets (Olist, BankSim, NYC Taxi) | **Not run** — synthetic data used | Download and run them before citing results |

**Suggested résumé bullets (only keep what you have verified yourself):**

* Designed and built a config-driven data quality and observability framework in Python with pluggable checks for schema drift, nulls, duplicates, referential integrity, freshness SLAs and volume/distribution anomalies (median/MAD baselines, PSI).
* Engineered idempotent, retry-safe validation runs with keyed upserts and deterministic run IDs; added severity-based alert routing with cooldown de-duplication and lineage-aware impact messages.
* Built a silent-failure detector that correlates Airflow task success with data-quality failures; exported health metrics through a Prometheus endpoint for Grafana dashboards.
* Wrote 60 unit and integration tests and an end-to-end defect-injection harness verifying exact detection counts with zero false positives on clean history; CI via GitHub Actions.
* Integrated Great Expectations, dbt test results, PySpark validation, and S3/CloudWatch/SNS (tested against mocked AWS).

Do **not** write numbers such as "monitored 100+ pipelines" or "processed 10M records daily" — the project did not do that. Use the demo's real numbers or numbers you generate yourself.

# 9. Next steps you can propose (shows judgment)

* Run on real Olist / NYC Taxi data and publish the results.
* Promote the median-baseline "accept new normal" workflow and anomaly feedback (mark an alert as a false positive to tune thresholds).
* OpenLineage ingestion instead of a hand-maintained `lineage.yaml`.
* Column-level auto-profiling to propose rules.
* A Snowflake-native metadata store using MERGE, and Terraform for the whole runtime (ECS/MWAA).
* Push-gateway or OpenTelemetry metrics if scraping a store is not desirable.
