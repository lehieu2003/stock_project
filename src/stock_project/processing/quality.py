from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from stock_project.processing.parsers import CandleRecord


@dataclass(frozen=True)
class QualityIssue:
    field: str
    message: str


def validate_candle(record: CandleRecord) -> list[QualityIssue]:
    issues: list[QualityIssue] = []
    if not record.ticker:
        issues.append(QualityIssue("ticker", "ticker must not be empty"))
    for field in ("open", "high", "low", "close"):
        value = getattr(record, field)
        if value < 0:
            issues.append(QualityIssue(field, f"{field} must be non-negative"))
    if record.volume < 0:
        issues.append(QualityIssue("volume", "volume must be non-negative"))
    if record.high < record.low:
        issues.append(QualityIssue("high", "high must be greater than or equal to low"))
    return issues


def validate_sentiment_score(score: float) -> list[QualityIssue]:
    if score < -1 or score > 1:
        return [QualityIssue("sentiment_score", "sentiment score must be in [-1, 1]")]
    return []


def ensure_no_issues(issues: Iterable[QualityIssue]) -> None:
    issue_list = list(issues)
    if issue_list:
        messages = "; ".join(f"{issue.field}: {issue.message}" for issue in issue_list)
        raise ValueError(messages)
