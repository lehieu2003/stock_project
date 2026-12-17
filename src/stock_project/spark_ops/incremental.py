"""Helpers for running lake jobs either incrementally (one date) or as a full rebuild.

Kept free of pyspark imports so the date/partition logic can be unit tested
without a Spark runtime.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import date
import os
from typing import Any

PROCESS_DATE_ENV = "PROCESS_DATE"


def resolve_process_date(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
) -> date | None:
    """Return the date to process, or None for a full rebuild.

    `--date YYYY-MM-DD` wins over the PROCESS_DATE environment variable.
    """
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--date")
    args, _ = parser.parse_known_args(list(argv) if argv is not None else None)
    environment = env if env is not None else os.environ
    value = (args.date or environment.get(PROCESS_DATE_ENV, "") or "").strip()
    return date.fromisoformat(value) if value else None


def ohlcv_raw_partition(process_date: date) -> str:
    """Raw OHLCV partition written by `ingest-ohlcv` for one trading date."""
    return f"date={process_date.isoformat()}"


def news_raw_partition(process_date: date) -> str:
    """Raw news partition written by `ingest-news` (keyed by the window start date)."""
    return f"time_from={process_date:%Y%m%d}"


def raw_partitions_for_date(process_date: date) -> set[str]:
    return {ohlcv_raw_partition(process_date), news_raw_partition(process_date)}


def partition_path(base_path: str, column: str, process_date: date) -> str:
    """Hive-style partition directory Spark writes for a DateType partition column."""
    return f"{base_path.rstrip('/')}/{column}={process_date.isoformat()}"


def write_partitioned_parquet(df: Any, output_path: str, partition_column: str, incremental: bool) -> None:
    """Overwrite only the partitions present in `df` when incremental, else the whole dataset.

    Dynamic partition overwrite makes a rerun for the same date idempotent: the
    date's partition is replaced, every other partition is left untouched.
    """
    mode = "dynamic" if incremental else "static"
    df.sparkSession.conf.set("spark.sql.sources.partitionOverwriteMode", mode)
    df.write.mode("overwrite").partitionBy(partition_column).parquet(output_path)
