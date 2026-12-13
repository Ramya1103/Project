"""Great Expectations (GX Core 1.x) adapter.

Translates Sentinel's YAML rules into a GX expectation suite, runs it, and converts the output back
into Sentinel ``CheckResult`` objects so GX findings flow through the same store, scorecard,
alerting and metrics as native checks. Use it when you want GX's expectation library / Data Docs
while keeping Sentinel's config-driven orchestration. Requires ``pip install great-expectations``.
"""
from __future__ import annotations

import uuid

import pandas as pd

from sentinel.core.config import DatasetConfig
from sentinel.core.models import CheckResult, Severity, Status

SUPPORTED = {"not_null", "unique", "positive", "range", "accepted_values", "regex"}


def build_expectations(cfg: DatasetConfig):
    """Return [(spec, expectation)] for every supported rule; unsupported ones are skipped by the caller."""
    from great_expectations import expectations as gxe

    pairs = []
    required = cfg.schema.get("required_columns")
    if required:
        pairs.append(({"type": "schema", "name": "required_columns"},
                      gxe.ExpectTableColumnsToMatchSet(column_set=list(required), exact_match=False)))
    for spec in cfg.validations:
        t, c = spec["type"], spec.get("column")
        if t == "not_null":
            e = gxe.ExpectColumnValuesToNotBeNull(column=c)
        elif t == "unique":
            e = gxe.ExpectColumnValuesToBeUnique(column=c)
        elif t == "positive":
            e = gxe.ExpectColumnValuesToBeBetween(column=c, min_value=0, strict_min=not spec.get("allow_zero", False))
        elif t == "range":
            e = gxe.ExpectColumnValuesToBeBetween(column=c, min_value=spec.get("min"), max_value=spec.get("max"))
        elif t == "accepted_values":
            e = gxe.ExpectColumnValuesToBeInSet(column=c, value_set=list(spec["values"]))
        elif t == "regex":
            e = gxe.ExpectColumnValuesToMatchRegex(column=c, regex=spec["pattern"])
        else:
            continue
        pairs.append((spec, e))
    return pairs


def run_ge_validations(df: pd.DataFrame, cfg: DatasetConfig) -> list[CheckResult]:
    import great_expectations as gx

    pairs = build_expectations(cfg)
    if not pairs:
        return []
    uid = uuid.uuid4().hex[:8]
    context = gx.get_context(mode="ephemeral")
    asset = context.data_sources.add_pandas(f"src_{uid}").add_dataframe_asset(name=cfg.name)
    batch_def = asset.add_batch_definition_whole_dataframe("whole")
    suite = context.suites.add(gx.ExpectationSuite(name=f"suite_{uid}"))
    for _, exp in pairs:
        suite.add_expectation(exp)
    vdef = context.validation_definitions.add(gx.ValidationDefinition(name=f"vd_{uid}", data=batch_def, suite=suite))
    outcome = vdef.run(batch_parameters={"dataframe": df})

    results: list[CheckResult] = []
    for (spec, _), res in zip(pairs, outcome.results):
        detail = res.result or {}
        bad = detail.get("unexpected_count")
        total = detail.get("element_count")
        sev = Severity.parse(spec.get("severity"), Severity.CRITICAL)
        results.append(CheckResult(
            dataset=cfg.name, check_type=f"ge_{spec['type']}", name=f"ge:{spec.get('name') or spec['type'] + ':' + str(spec.get('column'))}",
            status=Status.PASSED if res.success else Status.FAILED, severity=sev, column=spec.get("column"),
            message=("expectation met" if res.success else
                     (f"{bad} of {total} values violate the expectation" if bad is not None else "expectation not met")),
            observed=bad, failed_rows=bad, total_rows=total, dimension="validity",
            expected=res.expectation_config.type if res.expectation_config else None))
    return results
