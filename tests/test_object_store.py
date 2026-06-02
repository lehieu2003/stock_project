from __future__ import annotations

from types import SimpleNamespace

from stock_project.storage import object_store
from stock_project.storage.object_store import sync_local_raw_to_object_store


class FakeS3Client:
    def __init__(self) -> None:
        self.uploads: list[tuple[str, str, str]] = []

    def upload_file(self, filename: str, bucket: str, key: str) -> None:
        self.uploads.append((filename, bucket, key))


def test_sync_local_raw_to_object_store_uploads_json_with_lake_keys(tmp_path, monkeypatch):
    raw_dir = tmp_path / "raw" / "polygon" / "ohlcv" / "date=2025-06-03"
    raw_dir.mkdir(parents=True)
    raw_file = raw_dir / "ohlcv_aapl.json"
    raw_file.write_text('{"symbol": "AAPL"}', encoding="utf-8")
    fake_client = FakeS3Client()
    config = SimpleNamespace(
        local_data_lake_path=tmp_path,
        minio_bucket="stock-lake",
    )

    monkeypatch.setattr(object_store, "_s3_client", lambda _: fake_client)

    result = sync_local_raw_to_object_store(config)  # type: ignore[arg-type]

    assert result.files == 1
    assert result.bucket == "stock-lake"
    assert fake_client.uploads == [
        (str(raw_file), "stock-lake", "raw/polygon/ohlcv/date=2025-06-03/ohlcv_aapl.json")
    ]
