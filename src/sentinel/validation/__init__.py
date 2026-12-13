"""Importing this package registers every built-in check."""
from sentinel.observability import anomaly_detector, freshness_monitor, volume_monitor  # noqa: F401
from sentinel.validation import duplicate_validator, integrity_validator, null_validator, schema_validator  # noqa: F401
