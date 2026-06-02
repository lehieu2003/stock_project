from __future__ import annotations

from datetime import date

from stock_project.storage.lake_paths import LakePathBuilder, S3LakePathBuilder


def test_lake_path_with_date_partitions():
    path = LakePathBuilder("/stock").dataset_path(
        layer="raw",
        source="polygon",
        dataset="ohlcv",
        partition_date=date(2024, 1, 2),
    )

    assert path == "/stock/raw/polygon/ohlcv/year=2024/month=01/day=02"


def test_lake_path_with_snapshot_month():
    path = LakePathBuilder("/stock").dataset_path(
        layer="silver",
        source="sec_api",
        dataset="companies",
        snapshot_month="2024-06",
    )

    assert path == "/stock/silver/sec_api/companies/snapshot_month=2024-06"


def test_s3_lake_path_with_date_partitions():
    path = S3LakePathBuilder("stock-lake").dataset_path(
        layer="raw",
        source="polygon",
        dataset="ohlcv",
        partition_date=date(2025, 6, 3),
    )

    assert path == "s3a://stock-lake/raw/polygon/ohlcv/year=2025/month=06/day=03"
