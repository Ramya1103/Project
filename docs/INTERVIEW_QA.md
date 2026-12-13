---
title: "Sentinel — Interview Questions and Answers"
subtitle: "Answers are written in first person and match what the code actually does"
---

# How to use this

Answers describe the project as built. Where something was **not run** (real Airflow, Docker stack, live Postgres/Snowflake, real AWS), the answer says so — say the same in the interview. Rehearse the answers in your own words and open the referenced file while you do.

# Part A — Project and motivation

**Q1. Describe Sentinel in one minute.**
Sentinel is a config-driven data quality and observability framework. It validates datasets against rules and historical baselines, scores their health, alerts with downstream impact, and exposes metrics for Prometheus and Grafana. The core idea is that an orchestrator can report success while the data is wrong, so I monitor the data itself and correlate it with job outcomes.

**Q2. Why build this instead of using Great Expectations, Soda or Monte Carlo?**
Those are good tools, and I integrated Great Expectations through an adapter rather than competing with it. I built the framework to learn and demonstrate the operational layer around checks: historical baselines, idempotent retries, alert de-duplication, lineage-aware alerts, schema pinning, and the silent-failure join with Airflow. In a real company I would first evaluate buying or adopting an existing tool and build only the gaps.

**Q3. What is a "silent failure" and how do you detect it?**
A DAG task finishes with state success but the dataset it produced has a critical quality result for the same logical date. `silent_failures()` in `observability/pipeline_monitor.py` joins successful `pipeline_runs` (written by Airflow callbacks) to `runs` with status critical, matching task id to dataset name and the logical date inside the Airflow run id. It is exported as the `sentinel_silent_failures` metric and has a Prometheus alert rule.

**Q4. Who are the users and what do they do with the output?**
Data engineers get alerts and a runbook; dataset owners (an `owner` field in config) get routed issues; analysts and managers can read the HTML report or the scorecard. The scorecard gives a 0–100 score overall and per dimension (completeness, uniqueness, validity, consistency, timeliness, volume, schema, distribution).

**Q5. What was the hardest part?**
Making results trustworthy rather than merely producing checks: avoiding false positives on clean data, making retries not change verdicts, and making baselines robust. I built an end-to-end harness that injects known defects and asserts exact counts, and a 15-day clean-history test that asserts zero failures.

# Part B — Architecture and design

**Q6. Walk me through a run.**
Load config → resolve the dataset through a connector → build specs from `schema`, `freshness` and `validations` → run each spec through the check registry → each returns a `CheckResult` → compute the severity-weighted score and scorecard → add downstream assets from lineage → persist in one transaction → alert, report, optionally archive to S3 and publish CloudWatch metrics.

**Q7. How does config-driven validation work, and what are its limits?**
YAML declares datasets and rules; each rule has a `type` that maps to a function registered with `@register_check`. Adding a rule type is one function. The limit is expressiveness, so I added an `expression` check (a pandas expression every row must satisfy) for business logic, and the registry for anything else.

**Q8. Why a registry pattern?**
It keeps the engine closed for modification and open for extension. The engine knows only the interface `(df, spec, context) -> result(s)`. Built-ins and custom checks are treated identically, and unknown types produce an ERROR result instead of crashing.

**Q9. What happens when a check itself throws?**
The engine catches it and records a result with status ERROR and the exception message. The other checks still run, so one misconfigured rule (for example a misspelled column) doesn't hide real problems. ERROR counts as a failure in the score. If the dataset can't be loaded at all, that becomes a critical `source_available` result.

**Q10. How do you score quality?**
Severity-weighted pass ratio: critical 5, warning 2, info 1; skipped checks are ignored. For example, one failed critical plus one passed warning gives 2/7 ≈ 28.6. I'm aware any weighting is a policy choice, so the weights are documented and easy to change.

**Q11. Why SQLite and PostgreSQL for metadata rather than Snowflake?**
Local development needs zero infrastructure, and PostgreSQL is what the compose stack uses. I kept SQL to the portable subset (`ON CONFLICT DO UPDATE` works in both) and translate placeholders in one place. A Snowflake metadata store is not implemented — Snowflake appears only as a source connector — because Snowflake lacks `ON CONFLICT` and would need `MERGE`. I have not run the PostgreSQL backend against a live server yet.

**Q12. How is lineage handled?**
A simple edge list in `lineage.yaml`; `downstream_impact` does a cycle-safe breadth-first traversal, and `upstream_sources` does the reverse. It is hand-maintained, which is a limitation. In production I would ingest OpenLineage events or dbt's manifest.

**Q13. How would you add a new data source?**
Register a connector function with `@register_connector("name")` that returns a DataFrame from a `DatasetConfig`. Heavy dependencies are imported inside the function, so the core stays installable with just pandas, numpy and PyYAML.

# Part C — Data quality and statistics

**Q14. How does volume anomaly detection work?**
Three layers: an absolute floor (`minimum_records`), a percentage deviation from the median of the last up to 30 comparable runs, and an optional robust z-score. With `seasonality: weekday` it uses the same weekday if at least three such points exist. During warm-up (fewer than `min_history` runs, default 5) it only enforces the floor and says "baseline warming up". In the demo, 11,220 rows against a 20,000 baseline is −43.9%, exceeding the ±40% limit.

**Q15. Why median/MAD instead of mean and standard deviation?**
Mean and standard deviation are distorted by the very anomalies I'm trying to detect. One 10,000-row outlier in a history of ~100 ruins the baseline; the median barely moves. I scale MAD by 1.4826 so it is comparable to a standard deviation for normal data. A unit test demonstrates this. When history is flat (MAD = 0), any change is treated as infinitely surprising and identical values as zero.

**Q16. What is PSI and when would it fire?**
Population Stability Index compares the distribution of a numeric column to a baseline: Σ (actual% − expected%)·ln(actual% / expected%) over bins. I use the previous run's decile edges, with values outside the old range falling into the edge bins. Rules of thumb: below 0.1 stable, 0.1–0.25 moderate, above 0.25 major. It catches things like a 10× unit change that a count check never sees.

**Q17. Your `metric_anomaly` flagged the demo's mean amount. Isn't that too sensitive?**
Fair point. The history of daily means for 20,000 orders is very tight, so even a modest shift gives a large robust z (−6.1 in the demo). That is why it is a *warning*, configurable via `max_zscore`, and why I would tune thresholds per dataset using real history. I'd also want a feedback mechanism to mark false positives, which is on the roadmap.

**Q18. How do you handle schema drift?**
The first observed schema is pinned as the baseline. Later schemas are diffed: removed columns and non-widening type changes (for example integer→string, the classic `customer_id` case) are breaking and fail critically; new columns and integer→float are compatible. A persisting drift keeps failing until someone runs `sentinel schema-accept`, so changes are never silently absorbed.

**Q19. Your referential check had a bug. What was it?**
A nullable integer key becomes float in pandas, so `123` compared against `"123.0"` and nearly every row looked orphaned (98.5% in the demo). The end-to-end demo surfaced it because I check exact counts. I fixed it with key normalisation (whole floats map to integer strings) and a unit test with an int parent and a float child containing NaN. Lesson: tests with realistic nullable types, and exact-count assertions.

**Q20. How do you tolerate small error rates?**
`threshold_percent` on row-level rules: the check passes if the bad-row percentage is within the threshold. The default is zero.

**Q21. How is uniqueness counted?**
I report surplus duplicates (rows that repeat an earlier key), which matches "how many rows would be removed", and also store `rows_in_duplicate_groups`. Great Expectations counts every row in a duplicate group, so the numbers differ by design — I noted that in the adapter.

**Q22. How do you treat nulls in a positive-amount check?**
Nulls are not counted as non-positive; `not_null` reports them. That avoids double counting one defect in two checks.

# Part D — Reliability and idempotency

**Q23. What does idempotent mean here and how is it achieved?**
Re-running the same dataset for the same logical date yields the same stored state and verdict. `run_id` is a hash of dataset and logical date; results, metrics and profiles are keyed upserts; the S3 key is deterministic; and baselines read only data *before* the logical date so a retry never compares against itself. Tests assert one run row and one result row after three runs, and that the baseline is identical on a retry.

**Q24. How do you avoid alert storms?**
Routing by severity; a cooldown keyed by dataset plus the set of failing checks (so a new failure still alerts but a repeat doesn't); suppression of the same run being re-alerted on retry; and channel failures are caught so one broken channel can't block others. Alerts also include the downstream assets at risk.

**Q25. What if the metadata store is down?**
The run itself isn't protected by a queue or fallback today: persisting would raise and the task would fail, which is visible. For production I would add a local spool and replay, or write reports to S3 first and ingest asynchronously. I'd mention this as a known gap.

**Q26. Does a quality failure fail the DAG?**
It is configurable. `SentinelQualityOperator(fail_on_critical=True)` raises `AirflowException`, acting as a quality gate before publishing (see `sentinel_quality_gate_example`). The monitoring DAG uses `False` so it observes and alerts without turning the scheduler red. The CLI offers `--fail-on-critical` (exit code 2) for CI.

# Part E — Integrations

**Q27. How does Airflow integrate?**
Three pieces: a reusable `SentinelQualityOperator` (one task per dataset, templated logical date), task callbacks that write attempt-level records (state, duration, try number) into `pipeline_runs`, and two DAGs. I wrote and compiled them but have **not executed them in a real Airflow instance**, and I'd say so; the callback logic is tested with fake task contexts.

**Q28. How do you use dbt?**
`dbt test` results from `target/run_results.json` are parsed into Sentinel check results (pass/fail/error; dbt `warn` becomes a warning), mapped to models via the manifest's `depends_on`, and stored under a `dbt:<model>` dataset so they appear in the same scorecard and metrics. Without the manifest the model name can't be derived reliably, so the parser falls back to a model_column label and the docs recommend passing the manifest. The parser is tested on a hand-written results file; I haven't run dbt against a database in this project.

**Q29. When would you use the Spark engine and what does it support?**
When data no longer fits in pandas memory or already lives in a cluster. It supports not_null, unique, positive, range, accepted_values, freshness and volume_anomaly, using one aggregation per rule without collecting data to the driver. On a test fixture it gives the same results as pandas. On 1M rows in a 2-vCPU sandbox pandas took about 1 s and local Spark about 14 s, so Spark isn't free; it pays off at much larger scale or on real clusters.

**Q30. How does Great Expectations fit?**
An adapter converts Sentinel rules into a GX 1.x expectation suite, runs it on an ephemeral context, and converts the outcomes back into Sentinel results so they share storage, scoring and alerts. It is tested against the real library. It's optional because the native engine already covers the same checks.

**Q31. What do you do with AWS?**
S3 archive with Hive-style partitions (`dataset=…/dt=…`) so Athena or Snowflake external tables could query history; CloudWatch custom metrics (QualityScore, FailedChecks, CriticalFailures, RecordsProcessed); SNS alerts. Clients honour `AWS_ENDPOINT_URL` for LocalStack. These are tested against **moto mocks**, including an SNS→SQS round trip, but not against real AWS accounts. The Terraform (S3 with encryption/versioning/lifecycle, SNS, least-privilege IAM, CloudWatch alarm) is written but I haven't been able to run `terraform validate` or apply it.

**Q32. How do metrics reach Grafana?**
A small exporter renders Prometheus text format directly from the metadata store on each scrape (quality score, records, health, duration, freshness lag, check counts, pipeline failure ratio, p95 duration, retries, silent failures) and serves it over HTTP. Prometheus scrapes it; Grafana has a provisioned dashboard. I chose reading from the store so history survives restarts and the exporter stays stateless. The dashboard JSON and compose stack haven't been started and visually checked.

# Part F — Engineering practice

**Q33. How is it tested?**
60 tests: unit tests for each validator, schema drift, statistics, store/idempotency, config validation and alerting; integration tests for the defect-injection demo, no-false-positive history, schema change, the CLI exit code, dbt parsing, moto AWS, Airflow callbacks and silent failures, Prometheus output and HTTP endpoint, the GX adapter and Spark parity. Lint is ruff. CI runs on GitHub Actions (written; I haven't seen it run on GitHub).

**Q34. Tell me about a bug the tests caught.**
Three real ones: (1) the int/float referential mismatch above; (2) pandas 3 uses a dedicated string dtype, so my "is object dtype" check missed blank strings — the unit test caught it, and I now check string-like dtypes; (3) alert cooldown used wall-clock time instead of the run's time, which made a cooldown test fail — I now pass the event time through.

**Q35. How do you handle secrets?**
Config supports `${VAR:-default}` expansion; `.env.example` lists variables with no values; Snowflake credentials are read from the environment; compose uses LocalStack dummy credentials. In production I'd use a secrets manager and IAM roles rather than keys.

**Q36. How would you secure it?**
Least-privilege IAM (the Terraform policy limits S3 to the bucket, SNS to the topic, CloudWatch to the Sentinel namespace); read-only database credentials for sources; the exporter exposes only aggregate metrics; webhook URLs come from environment variables. Sample values in reports could contain PII, so I'd add column masking for samples before production use.

# Part G — Scale and production

**Q37. How would you scale to 100+ pipelines and billions of rows?**
Separate checks by cost: cheap metadata checks (freshness, counts) run against warehouse system tables or pushed-down SQL; heavy row-level checks run on Spark or in-warehouse SQL on partitions rather than full tables; run per-dataset tasks in parallel (the DAG does this); sample where acceptable; and store only aggregates plus small samples. The current pandas path is for moderate sizes.

**Q38. What would you change before putting this into production?**
Run and harden the untested parts (real Airflow, Compose, Postgres, Terraform); push validation down into the warehouse; add a spool for metadata-store outages; add authentication on the exporter; build threshold tuning with false-positive feedback; ingest lineage automatically; and add dashboards-as-code tests.

**Q39. How would you decide thresholds so people trust the alerts?**
Start in warning/observe mode, measure alert precision on historical data, tune per dataset, and only then promote rules to critical or to gating. Baseline warm-up and seasonality help avoid early false alarms. Alerts must carry actionable context: what failed, how much, who owns it, what is downstream.

**Q40. What would you do if a legitimate business change shifts the volume baseline?**
Today the median adapts as new values accumulate, but there would be several noisy days first. I'd add an explicit "accept new normal" action that resets the baseline window, analogous to `schema-accept`. I list this as a limitation.

# Part H — Behavioral and challenge questions

**Q41. What would you do differently if you started over?**
Write the end-to-end defect-injection harness first, since it caught my worst bug; run the Docker stack and Airflow early so integration issues surface sooner; and use real datasets alongside synthetic data.

**Q42. Is this running in production at a company?**
No. It's a portfolio project. I validated it with synthetic Olist-style data and defect injection, and with automated tests. The cloud and orchestration pieces are implemented but, as I describe, some are verified only with mocks or not yet executed. I'd rather be precise than overstate.

**Q43. How did you use AI assistance?**
(Answer truthfully for yourself.) A safe framing: "I used an AI assistant to accelerate scaffolding, then reviewed, ran and tested the code, and I can walk through any module." That is only honest if you actually reviewed and ran it — so do that before the interview.

**Q44. A stakeholder says the dashboard is wrong but Sentinel is green. What do you do?**
Green means "the rules I wrote passed", not "the data is correct". I'd reproduce the discrepancy, find which invariant was violated, add a rule or reconciliation check (for example revenue vs source-of-truth totals), run it against history to confirm it would have caught the problem, and put it in the runbook. Quality coverage grows from incidents.

**Q45. Why is data observability more than data testing?**
Testing asserts known rules at a point in time. Observability adds time: baselines, trends, freshness and volume behaviour, lineage, pipeline health, and alert operations. It finds "unknown unknowns" such as a quiet 45% volume drop with no rule written for it.

# Part I — Quick-fire

| Question | Short answer |
|---|---|
| Default severity of `freshness`? | warning |
| Default severity of `unique`, `not_null`, `referential`, `positive`, `schema`, `volume_anomaly`? | critical |
| Default warm-up for baselines? | 5 runs (`min_history`) |
| Baseline window? | median of up to 30 prior runs |
| MAD scale factor? | 1.4826 |
| PSI thresholds? | <0.1 stable, 0.1–0.25 moderate, >0.25 major |
| Run id? | sha1 of dataset + logical date (first 16 hex chars) |
| Metadata tables? | runs, check_results, metrics, schema_snapshots, profiles, alerts, pipeline_runs |
| Exit code for critical with `--fail-on-critical`? | 2 |
| Prometheus port in compose? | 9108 |
