"""Configuration loading and validation for datasets, rules and lineage."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

_ENV = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")


class ConfigError(ValueError):
    pass


def _expand_env(value: Any) -> Any:
    """Expand ${VAR} / ${VAR:-default} inside strings, recursively."""
    if isinstance(value, str):
        return _ENV.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    return value


def load_yaml(path: str | Path) -> dict[str, Any]:
    p = Path(path)
    if not p.exists():
        raise ConfigError(f"config file not found: {p}")
    with p.open() as fh:
        data = yaml.safe_load(fh) or {}
    return _expand_env(data)


@dataclass
class DatasetConfig:
    name: str
    source: str = "csv"           # csv | parquet | sqlite | postgres | snowflake | dataframe
    table: str | None = None
    path: str | None = None
    query: str | None = None
    engine: str = "pandas"        # pandas | spark
    owner: str | None = None
    freshness: dict[str, Any] = field(default_factory=dict)
    schema: dict[str, Any] = field(default_factory=dict)
    validations: list[dict[str, Any]] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass
class SentinelConfig:
    datasets: dict[str, DatasetConfig]
    defaults: dict[str, Any] = field(default_factory=dict)
    alerting: dict[str, Any] = field(default_factory=dict)
    lineage: dict[str, list[str]] = field(default_factory=dict)  # upstream -> [downstream]

    def dataset(self, name: str) -> DatasetConfig:
        try:
            return self.datasets[name]
        except KeyError as exc:
            raise ConfigError(f"unknown dataset '{name}'. Known: {sorted(self.datasets)}") from exc


KNOWN_SOURCES = {"csv", "parquet", "sqlite", "postgres", "snowflake", "dataframe"}


def parse_datasets(doc: dict[str, Any], base_dir: Path | None = None) -> dict[str, DatasetConfig]:
    out: dict[str, DatasetConfig] = {}
    for item in doc.get("datasets", []) or []:
        if "name" not in item:
            raise ConfigError("every dataset needs a 'name'")
        name = item["name"]
        if name in out:
            raise ConfigError(f"duplicate dataset '{name}'")
        source = item.get("source", "csv")
        if source not in KNOWN_SOURCES:
            raise ConfigError(f"dataset '{name}': unknown source '{source}'")
        path = item.get("path")
        if path and base_dir and not os.path.isabs(path):
            path = str((base_dir / path).resolve())
        for i, v in enumerate(item.get("validations", []) or []):
            if "type" not in v:
                raise ConfigError(f"dataset '{name}': validation #{i} missing 'type'")
        out[name] = DatasetConfig(
            name=name,
            source=source,
            table=item.get("table"),
            path=path,
            query=item.get("query"),
            engine=item.get("engine", "pandas"),
            owner=item.get("owner"),
            freshness=item.get("freshness") or {},
            schema=item.get("schema") or {},
            validations=item.get("validations") or [],
            raw=item,
        )
    return out


def load_config(
    datasets_path: str | Path = "config/datasets.yaml",
    rules_path: str | Path | None = "config/rules.yaml",
    lineage_path: str | Path | None = "config/lineage.yaml",
) -> SentinelConfig:
    dpath = Path(datasets_path)
    doc = load_yaml(dpath)
    datasets = parse_datasets(doc, base_dir=dpath.resolve().parent.parent)

    defaults: dict[str, Any] = {}
    alerting: dict[str, Any] = {}
    if rules_path and Path(rules_path).exists():
        rules = load_yaml(rules_path)
        defaults = rules.get("defaults", {})
        alerting = rules.get("alerting", {})

    lineage: dict[str, list[str]] = {}
    if lineage_path and Path(lineage_path).exists():
        for edge in load_yaml(lineage_path).get("edges", []) or []:
            lineage.setdefault(edge["upstream"], []).append(edge["downstream"])

    return SentinelConfig(datasets=datasets, defaults=defaults, alerting=alerting, lineage=lineage)
