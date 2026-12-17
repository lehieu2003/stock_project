"""A small data quality engine: SQL metrics evaluated against thresholds.

Each check computes one number over the batch being validated (exposed to the
SQL as the relation `batch`) and compares it with a threshold. Failing an
`error` check stops the pipeline; failing a `warn` check is recorded only.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import operator
from typing import Any

ERROR = "error"
WARN = "warn"

_OPERATORS: dict[str, Callable[[float, float], bool]] = {
    "==": operator.eq,
    "<=": operator.le,
    ">=": operator.ge,
    "<": operator.lt,
    ">": operator.gt,
}


@dataclass(frozen=True)
class MetricCheck:
    name: str
    dimension: str  # completeness, uniqueness, validity, consistency, volume, schema, freshness
    sql: str  # returns a single numeric value computed over `batch`
    op: str
    threshold: float
    severity: str = ERROR
    description: str = ""


@dataclass(frozen=True)
class CheckResult:
    dataset: str
    partition: str
    check_name: str
    dimension: str
    severity: str
    passed: bool
    observed_value: float | None
    threshold: float | None
    op: str | None
    details: str = ""

    @property
    def status(self) -> str:
        if self.passed:
            return "pass"
        return "fail" if self.severity == ERROR else "warn"


@dataclass
class DQReport:
    run_id: str
    dataset: str
    partition: str
    results: list[CheckResult] = field(default_factory=list)
    checked_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    @property
    def errors(self) -> list[CheckResult]:
        return [r for r in self.results if r.status == "fail"]

    @property
    def warnings(self) -> list[CheckResult]:
        return [r for r in self.results if r.status == "warn"]

    @property
    def ok(self) -> bool:
        return not self.errors

    def rows(self) -> list[dict[str, Any]]:
        return [
            {"run_id": self.run_id, "checked_at": self.checked_at, "status": r.status, **asdict(r)}
            for r in self.results
        ]

    def summary(self) -> str:
        lines = [
            f"DQ {self.dataset} [{self.partition}]: {len(self.results)} checks, "
            f"{len(self.errors)} failed, {len(self.warnings)} warnings"
        ]
        for r in self.results:
            if r.status != "pass":
                observed = "n/a" if r.observed_value is None else f"{r.observed_value:g}"
                expected = "" if r.op is None else f" (expected {r.op} {r.threshold:g})"
                lines.append(f"  {r.status.upper():4} {r.check_name}: observed={observed}{expected} {r.details}".rstrip())
        return "\n".join(lines)


def evaluate_metric(conn: Any, check: MetricCheck, dataset: str, partition: str) -> CheckResult:
    try:
        raw = conn.execute(check.sql).fetchone()[0]
    except Exception as exc:  # a broken check must surface as a failure, not crash the run
        return CheckResult(dataset, partition, check.name, check.dimension, check.severity, False, None,
                           check.threshold, check.op, f"check query failed: {exc}")
    observed = float(raw) if raw is not None else 0.0
    passed = _OPERATORS[check.op](observed, check.threshold)
    return CheckResult(dataset, partition, check.name, check.dimension, check.severity, passed, observed,
                       check.threshold, check.op, check.description if not passed else "")


def evaluate_schema(
    conn: Any,
    contract: dict[str, str],
    dataset: str,
    partition: str,
) -> list[CheckResult]:
    """Compare `batch` columns with a contract of column -> DuckDB type prefix.

    Missing columns and type changes are errors (downstream SQL would break or
    silently coerce); new columns are warnings (schema evolution to review).
    """
    actual = {name: dtype.upper() for name, dtype, *_ in conn.execute("DESCRIBE batch").fetchall()}
    missing = sorted(set(contract) - set(actual))
    changed = sorted(
        f"{name}: {actual[name]} (expected {expected})"
        for name, expected in contract.items()
        if name in actual and not actual[name].startswith(expected.upper())
    )
    added = sorted(set(actual) - set(contract))
    return [
        CheckResult(dataset, partition, "schema_missing_columns", "schema", ERROR, not missing, float(len(missing)),
                    0, "==", ", ".join(missing)),
        CheckResult(dataset, partition, "schema_type_changes", "schema", ERROR, not changed, float(len(changed)),
                    0, "==", "; ".join(changed)),
        CheckResult(dataset, partition, "schema_new_columns", "schema", WARN, not added, float(len(added)),
                    0, "==", ", ".join(added)),
    ]
