from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path


VALID_LAYERS = {"raw", "bronze", "silver", "gold", "logs"}


@dataclass(frozen=True)
class LakePathBuilder:
    base_path: str

    def dataset_path(
        self,
        layer: str,
        source: str,
        dataset: str,
        partition_date: date | None = None,
        snapshot_month: str | None = None,
    ) -> str:
        if layer not in VALID_LAYERS:
            raise ValueError(f"Unsupported lake layer: {layer}")
        root = self.base_path.rstrip("/") or "/"
        parts = [layer, source, dataset]
        if partition_date is not None:
            parts.extend(
                [
                    f"year={partition_date:%Y}",
                    f"month={partition_date:%m}",
                    f"day={partition_date:%d}",
                ]
            )
        if snapshot_month is not None:
            parts.append(f"snapshot_month={snapshot_month}")
        suffix = "/".join(part.strip("/") for part in parts if part)
        return f"{root}/{suffix}" if root != "/" else f"/{suffix}"


@dataclass(frozen=True)
class LocalLakePathBuilder:
    base_path: Path

    def dataset_path(
        self,
        layer: str,
        source: str,
        dataset: str,
        partition_date: date | None = None,
        snapshot_month: str | None = None,
    ) -> Path:
        hdfs_like = LakePathBuilder(str(self.base_path)).dataset_path(
            layer=layer,
            source=source,
            dataset=dataset,
            partition_date=partition_date,
            snapshot_month=snapshot_month,
        )
        return Path(hdfs_like)


@dataclass(frozen=True)
class S3LakePathBuilder:
    bucket: str
    scheme: str = "s3a"

    def dataset_path(
        self,
        layer: str,
        source: str,
        dataset: str,
        partition_date: date | None = None,
        snapshot_month: str | None = None,
    ) -> str:
        bucket = self.bucket.strip().strip("/")
        if not bucket:
            raise ValueError("S3 bucket must not be empty")
        prefix = LakePathBuilder("").dataset_path(
            layer=layer,
            source=source,
            dataset=dataset,
            partition_date=partition_date,
            snapshot_month=snapshot_month,
        ).lstrip("/")
        return f"{self.scheme}://{bucket}/{prefix}"
