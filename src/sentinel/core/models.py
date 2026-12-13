"""Domain models shared by every Sentinel module."""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"

    @property
    def rank(self) -> int:
        return {"info": 0, "warning": 1, "critical": 2}[self.value]

    @classmethod
    def parse(cls, value: "str | Severity | None", default: "Severity | None" = None) -> "Severity":
        if value is None:
            if default is None:
                raise ValueError("severity required")
            return default
        if isinstance(value, Severity):
            return value
        return cls(str(value).lower())


class Status(str, Enum):
    PASSED = "passed"
    FAILED = "failed"
    ERROR = "error"  # the check itself could not run (bad column, connector issue...)
    SKIPPED = "skipped"


# Quality dimensions used by the scorecard.
DIMENSIONS = ("completeness", "uniqueness", "validity", "consistency", "timeliness", "volume", "schema", "distribution")


@dataclass
class CheckResult:
    dataset: str
    check_type: str
    name: str
    status: Status
    severity: Severity
    message: str = ""
    column: str | None = None
    observed: Any = None
    expected: str | None = None
    dimension: str = "validity"
    failed_rows: int | None = None
    total_rows: int | None = None
    details: dict[str, Any] = field(default_factory=dict)
    duration_ms: float = 0.0

    @property
    def passed(self) -> bool:
        return self.status == Status.PASSED

    @property
    def is_problem(self) -> bool:
        return self.status in (Status.FAILED, Status.ERROR)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["status"] = self.status.value
        d["severity"] = self.severity.value
        return d


SEVERITY_WEIGHT = {Severity.CRITICAL: 5.0, Severity.WARNING: 2.0, Severity.INFO: 1.0}


def compute_quality_score(results: list[CheckResult]) -> float:
    """Severity-weighted pass ratio, 0-100. Errors count as failures; skipped are ignored."""
    scored = [r for r in results if r.status != Status.SKIPPED]
    if not scored:
        return 100.0
    total = sum(SEVERITY_WEIGHT[r.severity] for r in scored)
    good = sum(SEVERITY_WEIGHT[r.severity] for r in scored if r.passed)
    return round(100.0 * good / total, 2)


@dataclass
class DatasetReport:
    run_id: str
    dataset: str
    logical_date: str
    started_at: datetime
    finished_at: datetime | None = None
    records: int = 0
    results: list[CheckResult] = field(default_factory=list)
    downstream: list[str] = field(default_factory=list)

    @property
    def duration_seconds(self) -> float:
        if self.finished_at is None:
            return 0.0
        return round((self.finished_at - self.started_at).total_seconds(), 3)

    @property
    def passed(self) -> list[CheckResult]:
        return [r for r in self.results if r.passed]

    @property
    def failed(self) -> list[CheckResult]:
        return [r for r in self.results if r.is_problem]

    @property
    def critical_failures(self) -> list[CheckResult]:
        return [r for r in self.failed if r.severity == Severity.CRITICAL]

    @property
    def quality_score(self) -> float:
        return compute_quality_score(self.results)

    @property
    def status(self) -> str:
        if self.critical_failures:
            return "critical"
        if self.failed:
            return "warning"
        return "healthy"

    def scorecard(self) -> dict[str, float]:
        """Score per quality dimension (only dimensions that were measured)."""
        out: dict[str, float] = {}
        for dim in DIMENSIONS:
            subset = [r for r in self.results if r.dimension == dim]
            if subset:
                out[dim] = compute_quality_score(subset)
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dataset": self.dataset,
            "logical_date": self.logical_date,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "duration_seconds": self.duration_seconds,
            "records": self.records,
            "status": self.status,
            "quality_score": self.quality_score,
            "checks_passed": len(self.passed),
            "checks_failed": len(self.failed),
            "scorecard": self.scorecard(),
            "downstream_impact": self.downstream,
            "results": [r.to_dict() for r in self.results],
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, default=str)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)
