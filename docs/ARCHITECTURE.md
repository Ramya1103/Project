# Architecture

## Execution flow (one dataset, one logical date)

1. **Load config** (`datasets.yaml`, `rules.yaml`, `lineage.yaml`) → typed `SentinelConfig`; unknown sources / duplicate datasets / rules without `type` fail fast with a clear `ConfigError`. `${VAR:-default}` expansion keeps secrets out of YAML.
2. **Resolve source** through the connector registry (csv, parquet, sqlite, postgres, snowflake). A load failure becomes a *critical* `source_available` finding.
3. **Build specs**: the `schema:` and `freshness:` blocks are turned into checks alongside `validations:`; colliding auto-names get `#n` suffixes so no result is overwritten.
4. **Run checks** through the registry. Each returns `CheckResult` (status, severity, dimension, observed/expected, failed rows, sample, details). Exceptions → `ERROR` result.
5. **Score & persist**: severity-weighted score, per-dimension scorecard, downstream impact from lineage; `save_report` runs in one transaction (delete+upsert) keyed by `run_id`.
6. **Alert**: `AlertManager` builds one message per dataset, routes by severity, de-duplicates by (dataset, failing set) within a cooldown, suppresses same-run retries.
7. **Publish**: JSON/HTML report, optional S3 archive (`dataset=/dt=` partitions), CloudWatch metrics; Prometheus exporter reads the store on each scrape.

## Idempotency & retries
`run_id = sha1(dataset|logical_date)`; metrics/profiles/pipeline rows use composite primary keys with `ON CONFLICT DO UPDATE`; the S3 key is deterministic; baselines query `logical_date < current`. Therefore a retry produces the same rows, the same verdict and the same (suppressed) alert.

## Baselines
* Volume: median of last ≤30 comparable runs (same weekday if `seasonality: weekday` and ≥3 points); warm-up period (`min_history`, default 5) passes with a note.
* Metric anomaly: robust z = (x − median) / (1.4826·MAD); flat history ⇒ any change is infinite z.
* Distribution drift: PSI against the previous run's decile bin edges (<0.1 stable, 0.1–0.25 moderate, >0.25 major).

## Schema evolution
First observed schema is pinned. Later runs diff against the pinned baseline: removed columns and non-widening type changes are breaking (critical), additive columns and int→float are compatible. Drift is not silently accepted; `sentinel schema-accept <dataset>` promotes the latest snapshot.

## Storage
Tables: `runs`, `check_results`, `metrics`, `schema_snapshots`, `profiles`, `alerts`, `pipeline_runs`. SQL is the portable subset of SQLite/PostgreSQL; only placeholder style differs (translated in one place).

## Observability of pipelines
Airflow callbacks (`on_success/on_failure/on_retry`) write task attempts. `pipeline_summary` gives failure ratio, retries, p95 duration; `silent_failures` joins them with critical quality runs.

## Extension points
`@register_check`, `@register_connector`, alert `Channel` protocol (anything with `.send(alert)`), `MetadataStore` backend by URL.
