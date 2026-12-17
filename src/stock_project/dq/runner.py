"""Run DQ suites against Silver partitions and raw payloads; persist results to DuckDB."""

from __future__ import annotations

from datetime import date, datetime, timezone
import json
from pathlib import Path
import tempfile
from typing import Any

from stock_project.config import AppConfig
from stock_project.dq.checks import ERROR, WARN, CheckResult, DQReport, evaluate_metric, evaluate_schema
from stock_project.dq.suites import RAW_CONTRACTS, silver_suite
from stock_project.storage.object_store import select_raw_files

DQ_RESULTS_DDL = """
CREATE TABLE IF NOT EXISTS dq_results (
    run_id TEXT NOT NULL,
    checked_at TIMESTAMP NOT NULL,
    dataset TEXT NOT NULL,
    partition TEXT NOT NULL,
    check_name TEXT NOT NULL,
    dimension TEXT NOT NULL,
    severity TEXT NOT NULL,
    status TEXT NOT NULL,
    passed BOOLEAN NOT NULL,
    observed_value DOUBLE,
    threshold DOUBLE,
    op TEXT,
    details TEXT
)
"""

# Row count below this fraction of the recent average is flagged as a likely partial load.
ROW_COUNT_DROP_RATIO = 0.5
HISTORY_MIN_PARTITIONS = 3


def run_silver_dq(
    config: AppConfig,
    dataset: str,
    process_date: date | None = None,
    record: bool = True,
) -> DQReport:
    import duckdb

    from stock_project.warehouse_ops.duckdb import _download_silver_parquet, silver_partition_prefix

    suite = silver_suite(dataset, process_date)
    partition = f"{suite.partition_column}={process_date.isoformat()}" if process_date else "all"
    report = DQReport(run_id=_run_id(suite.dataset), dataset=suite.dataset, partition=partition)

    with tempfile.TemporaryDirectory(prefix=f"stock_project_dq_{dataset}_") as tmp_dir:
        prefix = silver_partition_prefix(suite.silver_prefix, suite.partition_column, process_date)
        files = _download_silver_parquet(config, prefix, Path(tmp_dir))
        if not files:
            report.results.append(
                CheckResult(suite.dataset, partition, "row_count", "volume", ERROR, False, 0.0, 1, ">=",
                            f"no parquet files under {prefix}")
            )
        else:
            with duckdb.connect() as conn:
                conn.execute(
                    "CREATE TEMP TABLE batch AS SELECT * FROM read_parquet(?, hive_partitioning = true, union_by_name = true)",
                    [[str(p) for p in files]],
                )
                report.results.extend(evaluate_schema(conn, suite.contract, suite.dataset, partition))
                for check in (*suite.checks, *suite.partition_checks):
                    report.results.append(evaluate_metric(conn, check, suite.dataset, partition))

    if process_date is not None:
        history_check = _row_count_vs_history(config.duckdb_path, report)
        if history_check is not None:
            report.results.append(history_check)

    if record:
        record_results(config.duckdb_path, report)
    return report


def run_raw_contract_dq(config: AppConfig, process_date: date, record: bool = True) -> list[DQReport]:
    """Check raw JSON payloads for one date against the provider contracts."""
    raw_root = config.local_data_lake_path / "raw"
    files = select_raw_files(raw_root, process_date) if raw_root.exists() else []
    reports: list[DQReport] = []
    for source_dataset, contract in RAW_CONTRACTS.items():
        dataset_files = [path for path in files if path.relative_to(raw_root).as_posix().startswith(source_dataset + "/")]
        partition = f"date={process_date.isoformat()}"
        report = DQReport(run_id=_run_id(contract.dataset), dataset=contract.dataset, partition=partition)
        if not dataset_files:
            report.results.append(
                CheckResult(contract.dataset, partition, "raw_files_present", "completeness", WARN, False, 0.0, 1,
                            ">=", "no raw files for this date")
            )
        else:
            report.results.extend(_check_raw_files(contract, dataset_files, partition))
        if record:
            record_results(config.duckdb_path, report)
        reports.append(report)
    return reports


def _check_raw_files(contract, files: list[Path], partition: str) -> list[CheckResult]:
    missing: dict[str, set[str]] = {}
    unexpected: set[str] = set()
    unreadable: list[str] = []
    records = 0
    for path in files:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            unreadable.append(f"{path.name}: {exc}")
            continue
        items: list[Any]
        if contract.record_path is None:
            items = [payload]
        else:
            items = payload.get(contract.record_path) if isinstance(payload, dict) else None
            if not isinstance(items, list):
                # e.g. Alpha Vantage rate-limit body {"Information": "..."} instead of a feed.
                keys = ", ".join(sorted(payload)) if isinstance(payload, dict) else type(payload).__name__
                missing.setdefault(path.name, set()).add(f"{contract.record_path} (got: {keys})")
                continue
        for item in items:
            records += 1
            if not isinstance(item, dict):
                missing.setdefault(path.name, set()).add("<record is not an object>")
                continue
            absent = contract.required - item.keys()
            if absent:
                missing.setdefault(path.name, set()).update(absent)
            unexpected |= item.keys() - contract.required - contract.optional

    missing_detail = "; ".join(f"{name}: {', '.join(sorted(keys))}" for name, keys in sorted(missing.items()))
    return [
        CheckResult(contract.dataset, partition, "raw_unreadable_files", "validity", ERROR, not unreadable,
                    float(len(unreadable)), 0, "==", "; ".join(unreadable)),
        CheckResult(contract.dataset, partition, "raw_missing_required_fields", "schema", ERROR, not missing,
                    float(len(missing)), 0, "==", missing_detail),
        CheckResult(contract.dataset, partition, "raw_new_fields", "schema", WARN, not unexpected,
                    float(len(unexpected)), 0, "==", ", ".join(sorted(unexpected))),
        CheckResult(contract.dataset, partition, "raw_record_count", "volume", WARN, records > 0,
                    float(records), 1, ">=", "" if records else "payloads contain no records"),
    ]


def _row_count_vs_history(duckdb_path: Path, report: DQReport) -> CheckResult | None:
    current = next((r for r in report.results if r.check_name == "row_count" and r.observed_value is not None), None)
    if current is None or not duckdb_path.exists():
        return None
    import duckdb

    with duckdb.connect(str(duckdb_path), read_only=True) as conn:
        exists = conn.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = 'dq_results'"
        ).fetchone()[0]
        if not exists:
            return None
        # Latest passing row_count per other partition, most recent partitions first.
        history = conn.execute(
            """
            SELECT observed_value FROM (
                SELECT partition, observed_value,
                       row_number() OVER (PARTITION BY partition ORDER BY checked_at DESC) AS rn
                FROM dq_results
                WHERE dataset = ? AND check_name = 'row_count' AND passed AND partition <> ?
            ) WHERE rn = 1
            ORDER BY partition DESC
            LIMIT 10
            """,
            [report.dataset, report.partition],
        ).fetchall()
    if len(history) < HISTORY_MIN_PARTITIONS:
        return None
    baseline = sum(value for (value,) in history) / len(history)
    minimum = baseline * ROW_COUNT_DROP_RATIO
    passed = current.observed_value >= minimum
    return CheckResult(report.dataset, report.partition, "row_count_vs_history", "volume", WARN, passed,
                       current.observed_value, round(minimum, 2), ">=",
                       "" if passed else f"recent average is {baseline:.1f} rows over {len(history)} partitions")


def record_results(duckdb_path: Path, report: DQReport) -> None:
    import duckdb

    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    rows = report.rows()
    if not rows:
        return
    with duckdb.connect(str(duckdb_path)) as conn:
        conn.execute(DQ_RESULTS_DDL)
        conn.executemany(
            """
            INSERT INTO dq_results (run_id, checked_at, dataset, partition, check_name, dimension, severity,
                                    status, passed, observed_value, threshold, op, details)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                [row["run_id"], row["checked_at"], row["dataset"], row["partition"], row["check_name"],
                 row["dimension"], row["severity"], row["status"], row["passed"], row["observed_value"],
                 row["threshold"], row["op"], row["details"]]
                for row in rows
            ],
        )


def _run_id(dataset: str) -> str:
    return f"dq_{dataset}_{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}"
