import os
from datetime import UTC, datetime

import pytest

from reconspark.storage.snapshots import (
    Snapshot,
    SnapshotError,
    create_run_directory,
    current_snapshot,
    load_snapshot,
    publish_snapshot,
    record_snapshot,
)


def snapshot(run_id: str) -> Snapshot:
    return Snapshot(
        run_id=run_id,
        created_at=datetime(2026, 1, 10, tzinfo=UTC),
        rule_version="1.0.0",
        rules_fingerprint="abc",
        batch_ids=("batch_001",),
        counts={"orders": {"valid": 1}},
    )


def test_latest_published_run_is_current(tmp_path):
    assert current_snapshot(tmp_path) is None
    for run_id in ("run_1", "run_2"):
        create_run_directory(tmp_path, run_id)
        publish_snapshot(tmp_path, snapshot(run_id))
        assert current_snapshot(tmp_path) == snapshot(run_id)


def test_interrupted_publication_keeps_the_previous_run(tmp_path, monkeypatch):
    def fail(*_):
        raise OSError("interrupted")

    for run_id in ("run_1", "run_2"):
        create_run_directory(tmp_path, run_id)
    publish_snapshot(tmp_path, snapshot("run_1"))
    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError, match="interrupted"):
        publish_snapshot(tmp_path, snapshot("run_2"))
    assert current_snapshot(tmp_path) == snapshot("run_1")


def test_run_identifier_cannot_be_reused(tmp_path):
    create_run_directory(tmp_path, "run_1")
    with pytest.raises(SnapshotError, match="already exists"):
        create_run_directory(tmp_path, "run_1")


def test_run_without_data_cannot_be_published(tmp_path):
    with pytest.raises(SnapshotError, match="has no data"):
        publish_snapshot(tmp_path, snapshot("run_1"))


def test_recorded_run_is_readable_but_not_current(tmp_path):
    for run_id in ("run_1", "run_2", "run_3"):
        create_run_directory(tmp_path, run_id)
    publish_snapshot(tmp_path, snapshot("run_1"))
    record_snapshot(tmp_path, snapshot("run_2"))
    assert current_snapshot(tmp_path) == snapshot("run_1")
    assert load_snapshot(tmp_path, "run_2") == snapshot("run_2")
    with pytest.raises(SnapshotError, match="missing or incomplete"):
        load_snapshot(tmp_path, "run_3")


@pytest.mark.parametrize("content", ["{", "{}", "[]"])
def test_damaged_pointer_is_reported(tmp_path, content):
    (tmp_path / "CURRENT.json").write_text(content, encoding="utf-8")
    with pytest.raises(SnapshotError, match="Cannot read"):
        current_snapshot(tmp_path)
