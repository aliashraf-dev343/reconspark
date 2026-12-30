import os
from datetime import UTC, datetime

import pytest

from reconspark.ingestion.manifests import (
    BatchManifest,
    BronzeIntegrityError,
    DatasetManifest,
    FileFingerprint,
    IngestionError,
    list_batches,
    read_manifest,
    validate_batch_id,
    write_manifest,
)

MANIFEST = BatchManifest(
    batch_id="batch_001",
    ingestion_ts=datetime(2026, 1, 10, tzinfo=UTC),
    datasets={
        "orders": DatasetManifest(
            source_file="orders.csv",
            source=FileFingerprint(10, "abc"),
            row_count=2,
            malformed_count=1,
            stored_files={"orders/batch_001/part-0.parquet": FileFingerprint(20, "def")},
        )
    },
)


def test_manifest_round_trip(tmp_path):
    write_manifest(tmp_path, MANIFEST)
    assert read_manifest(tmp_path, "batch_001") == MANIFEST
    assert list_batches(tmp_path) == ["batch_001"]


def test_missing_manifest_is_none(tmp_path):
    assert read_manifest(tmp_path, "batch_001") is None
    assert list_batches(tmp_path) == []


def test_interrupted_write_leaves_no_manifest(tmp_path, monkeypatch):
    def fail(*_):
        raise OSError("interrupted")

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError, match="interrupted"):
        write_manifest(tmp_path, MANIFEST)
    assert list((tmp_path / "_manifests").iterdir()) == []


@pytest.mark.parametrize("content", ["{", "{}", "[]", '{"datasets": {"orders": {}}}'])
def test_damaged_manifest_is_reported(tmp_path, content):
    (tmp_path / "_manifests").mkdir()
    (tmp_path / "_manifests" / "batch_001.json").write_text(content, encoding="utf-8")
    with pytest.raises(BronzeIntegrityError, match="Cannot read manifest"):
        read_manifest(tmp_path, "batch_001")


@pytest.mark.parametrize("batch_id", ["", "..", "../other", "a/b", "a\\b", "C:x", "-x", "a" * 101])
def test_unsafe_batch_identifiers_are_rejected(batch_id):
    with pytest.raises(IngestionError, match="Invalid batch identifier"):
        validate_batch_id(batch_id)
