import csv
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F  # noqa: N812

from reconspark.ingestion import bronze as bronze_module
from reconspark.ingestion.bronze import ingest_batch, read_bronze
from reconspark.ingestion.manifests import (
    BatchConflictError,
    BronzeIntegrityError,
    IngestionError,
    list_batches,
    read_manifest,
)
from reconspark.transformations.schemas import SOURCE_SCHEMAS, bronze_schema

FIXTURE_INPUT = Path(__file__).parents[1] / "fixtures" / "input"
INGESTED_AT = datetime(2026, 1, 10, tzinfo=UTC)
LATER = datetime(2026, 1, 12, tzinfo=UTC)


@pytest.fixture
def source(tmp_path) -> Path:
    return Path(shutil.copytree(FIXTURE_INPUT / "batch_001", tmp_path / "source"))


@pytest.fixture
def bronze(tmp_path) -> Path:
    return tmp_path / "bronze"


def stored_state(bronze: Path) -> dict[str, tuple[bytes, int]]:
    return {
        path.relative_to(bronze).as_posix(): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in bronze.rglob("*")
        if path.is_file()
    }


def test_source_values_are_preserved_with_metadata(spark, source, bronze):
    result = ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    assert not result.already_ingested
    for dataset, schema in SOURCE_SCHEMAS.items():
        with (source / f"{dataset}.csv").open(encoding="utf-8", newline="") as file:
            expected = [
                tuple(value or None for value in row.values()) for row in csv.DictReader(file)
            ]
        stored = read_bronze(spark, bronze, dataset)
        # Spark marks every column of a file source as nullable, so nullability is not compared.
        assert [(field.name, field.dataType) for field in stored.schema] == [
            (field.name, field.dataType) for field in bronze_schema(schema)
        ]
        rows = stored.select(*schema.names).collect()
        assert sorted(map(str, map(tuple, rows))) == sorted(map(str, expected))
        assert result.manifest.datasets[dataset].row_count == len(expected)

        metadata = stored.select(
            F.unix_seconds("ingestion_ts"), "batch_id", "source_file"
        ).distinct()
        assert [tuple(row) for row in metadata.collect()] == [
            (int(INGESTED_AT.timestamp()), "batch_001", f"{dataset}.csv")
        ]


def test_malformed_line_is_kept_in_full(spark, source, bronze):
    with (source / "settlements.csv").open("a", encoding="utf-8", newline="") as file:
        file.write("EVT-X,SET-X,PAY-X,100,2026-01-06T10:00:00Z,USD,unexpected\n")
    result = ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    assert result.manifest.datasets["settlements"].malformed_count == 2
    malformed = read_bronze(spark, bronze, "settlements").where("_corrupt_record IS NOT NULL")
    assert {row["_corrupt_record"] for row in malformed.collect()} == {
        "EVT-S810,SET-810",
        "EVT-X,SET-X,PAY-X,100,2026-01-06T10:00:00Z,USD,unexpected",
    }


def test_repeated_ingestion_changes_nothing(spark, source, bronze):
    first = ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    before = stored_state(bronze)
    second = ingest_batch(spark, source, bronze, "batch_001", LATER)
    assert second.already_ingested
    assert second.manifest == first.manifest
    assert stored_state(bronze) == before


def test_reused_batch_identifier_with_different_contents_fails(spark, source, bronze):
    ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    before = stored_state(bronze)
    payments = source / "payments.csv"
    payments.write_bytes(payments.read_bytes().replace(b"50000", b"50001", 1))
    with pytest.raises(BatchConflictError, match="different contents for: payments"):
        ingest_batch(spark, source, bronze, "batch_001", LATER)
    assert stored_state(bronze) == before


def test_batches_accumulate(spark, bronze):
    for batch_id in ("batch_001", "batch_002"):
        ingest_batch(spark, FIXTURE_INPUT / batch_id, bronze, batch_id, INGESTED_AT)
    assert list_batches(bronze) == ["batch_001", "batch_002"]
    counts = read_bronze(spark, bronze, "payments").groupBy("batch_id").count().collect()
    assert {row["batch_id"]: row["count"] for row in counts} == {"batch_001": 34, "batch_002": 3}
    assert read_bronze(spark, bronze, "payments", ["batch_002"]).count() == 3


def test_interrupted_ingestion_is_invisible_and_can_be_repeated(spark, source, bronze, monkeypatch):
    def fail(*_):
        raise OSError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(bronze_module, "write_manifest", fail)
        with pytest.raises(OSError, match="interrupted"):
            ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    assert (bronze / "orders" / "batch_001").exists()
    assert list_batches(bronze) == []
    assert read_bronze(spark, bronze, "orders").count() == 0

    result = ingest_batch(spark, source, bronze, "batch_001", LATER)
    assert len(result.recovered) == 3
    assert all(path.exists() for path in result.recovered)
    assert read_bronze(spark, bronze, "orders").count() == 19


def test_modified_bronze_data_is_detected(spark, source, bronze):
    ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    stored = next((bronze / "orders" / "batch_001").glob("*.parquet"))
    content = bytearray(stored.read_bytes())
    content[len(content) // 2] ^= 0xFF
    stored.write_bytes(content)
    with pytest.raises(BronzeIntegrityError, match="modified after ingestion"):
        read_bronze(spark, bronze, "orders")
    with pytest.raises(BronzeIntegrityError, match="modified after ingestion"):
        ingest_batch(spark, source, bronze, "batch_001", LATER)

    stored.unlink()
    with pytest.raises(BronzeIntegrityError, match="differ from the manifest"):
        read_bronze(spark, bronze, "orders")


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (b"", "header must be"),
        (b"order_id,customer_id\n", "header must be"),
        (b"customer_id,order_id,order_ts,expected_amount_cents,currency\n", "header must be"),
        (None, "Cannot read source file"),
        (
            b"order_id,customer_id,order_ts,expected_amount_cents,currency\n\xff\xfe,,,,\n",
            "not valid UTF-8",
        ),
    ],
)
def test_unusable_source_file_fails_the_whole_batch(spark, source, bronze, content, message):
    if content is None:
        (source / "orders.csv").unlink()
    else:
        (source / "orders.csv").write_bytes(content)
    with pytest.raises(IngestionError, match=message):
        ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    assert not bronze.exists()


def test_empty_batch_is_ingested(spark, source, bronze):
    for path in source.glob("*.csv"):
        path.write_bytes(path.read_bytes().splitlines(keepends=True)[0])
    result = ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    assert {details.row_count for details in result.manifest.datasets.values()} == {0}
    assert read_bronze(spark, bronze, "orders").count() == 0


def test_path_that_is_too_long_fails_before_writing(spark, source, bronze, monkeypatch):
    def fail(*_, **__):
        raise FileNotFoundError("path too long")

    monkeypatch.setattr(Path, "touch", fail)
    with pytest.raises(IngestionError, match="shorter path or enable long paths"):
        ingest_batch(spark, source, bronze, "batch_001", INGESTED_AT)
    assert list(bronze.rglob("*")) == [bronze / "_staging"]


def test_unknown_batch_cannot_be_read(spark, bronze):
    assert read_manifest(bronze, "batch_009") is None
    with pytest.raises(IngestionError, match="has not been ingested"):
        read_bronze(spark, bronze, "orders", ["batch_009"])


def test_ingestion_time_needs_a_timezone(spark, source, bronze):
    with pytest.raises(IngestionError, match="timezone"):
        ingest_batch(spark, source, bronze, "batch_001", datetime(2026, 1, 10))
