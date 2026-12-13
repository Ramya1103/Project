# Runbook

| Alert | Meaning | First actions |
|---|---|---|
| `volume_anomaly` critical | Row count outside baseline or below floor | Check upstream extract logs; compare `runs.records` history; confirm partial load vs real business dip |
| `freshness` warning | Newest record older than SLA | Check source latency / scheduler; see `sentinel_dataset_freshness_lag_minutes` |
| `schema` critical | Removed column or breaking type change | Contact the owning team (`owner:` in config); if intentional run `sentinel schema-accept <dataset>` |
| `referential` critical | Orphan keys | Check load order (parents before children) and late-arriving dimensions |
| `SilentFailureDetected` | DAG green, data critical | Treat as an incident: block downstream publish, notify consumers listed in the alert |

Retries are safe: re-running a task for the same logical date overwrites its results.
