import json
from collections import Counter
from pathlib import Path

import pytest
from helpers import FIXTURES, RULES, read_csv
from pyspark.sql import functions as F  # noqa: N812

from reconspark.ingestion.manifests import IngestionError, list_batches
from reconspark.pipelines import silver as pipeline
from reconspark.pipelines.silver import (
    build_silver,
    read_duplicates,
    read_quarantine,
    read_silver,
)
from reconspark.storage.snapshots import SnapshotError, current_snapshot
from reconspark.transformations.schemas import SOURCE_SCHEMAS
from reconspark.validation.data_quality import DataQualityError


def assert_matches_expected(spark, silver: Path, expected: Path, as_of: str) -> None:
    quarantined = Counter(
        (row["dataset"], row["batch_id"], row["event_key"], *row["reason_codes"])
        for row in read_quarantine(spark, silver).collect()
    )
    assert quarantined == {
        (row["dataset"], row["batch_id"], row["event_key"], row["reason_code"]): int(
            row["record_count"]
        )
        for row in read_csv(expected / "quarantine.csv")
    }
    duplicates = Counter(
        (row["dataset"], row["batch_id"], row["event_key"])
        for row in read_duplicates(spark, silver).collect()
    )
    assert duplicates == {
        (row["dataset"], row["batch_id"], row["event_key"]): int(row["removed_count"])
        for row in read_csv(expected / "duplicates.csv")
    }

    orders = read_silver(spark, silver, "orders").select("order_id", "expected_amount_cents")
    assert sorted(map(tuple, orders.collect())) == sorted(
        (row["order_id"], int(row["expected_amount_cents"]))
        for row in read_csv(expected / as_of / "order_reconciliation.csv")
    )
    signed = F.when(F.col("event_type") == "refund", -F.col("amount_cents")).otherwise(
        F.col("amount_cents")
    )
    payments = read_silver(spark, silver, "payments").select("payment_id", signed, "fee_cents")
    settlement_results = read_csv(expected / as_of / "settlement_reconciliation.csv")
    assert sorted(map(tuple, payments.collect())) == sorted(
        (row["payment_id"], int(row["signed_amount_cents"]), int(row["fee_cents"]))
        for row in settlement_results
    )
    settled = (
        read_silver(spark, silver, "settlements").agg(F.sum("settled_amount_cents")).first()[0]
    )
    orphaned = sum(
        int(row["amount_cents"])
        for row in read_csv(expected / as_of / "orphans.csv")
        if row["status"] == "ORPHAN_SETTLEMENT"
    )
    matched = sum(int(row["actual_settlement_cents"]) for row in settlement_results)
    assert settled == matched + orphaned


def test_fixtures_produce_the_hand_written_results(spark, fixture_bronze, tmp_path):
    snapshot = build_silver(spark, fixture_bronze, tmp_path, RULES, "run_1")
    assert snapshot.counts == {
        "orders": {"valid": 19, "duplicate": 0, "quarantined": 1},
        "payments": {"valid": 25, "duplicate": 2, "quarantined": 10},
        "settlements": {"valid": 23, "duplicate": 0, "quarantined": 1},
    }
    assert current_snapshot(tmp_path) == snapshot
    assert_matches_expected(spark, tmp_path, FIXTURES / "expected", "as_of_2026-01-11")


def test_generated_data_produces_the_generated_results(spark, generated, tmp_path):
    build_silver(spark, generated / "bronze", tmp_path, RULES, "run_1")
    assert_matches_expected(spark, tmp_path, generated / "expected", "as_of_2026-01-11")


def test_quarantine_keeps_the_original_values(spark, fixture_bronze, tmp_path):
    build_silver(spark, fixture_bronze, tmp_path, RULES, "run_1", ["batch_001"])
    rows = {
        row["event_key"]: row
        for row in read_quarantine(spark, tmp_path).collect()
        if row["event_key"] in ("EVT-P803", "EVT-S810")
    }
    source = json.loads(rows["EVT-P803"]["source_record"])
    assert list(source) == SOURCE_SCHEMAS["payments"].names
    assert (source["amount_cents"], source["original_payment_id"]) == ("12.50", None)
    assert rows["EVT-P803"]["source_file"] == "payments.csv"
    assert rows["EVT-S810"]["_corrupt_record"] == "EVT-S810,SET-810"


def test_repeated_run_produces_the_same_records(spark, fixture_bronze, tmp_path):
    results = []
    for run_id in ("run_1", "run_2"):
        build_silver(spark, fixture_bronze, tmp_path, RULES, run_id)
        results.append(
            {
                dataset: sorted(map(str, read_silver(spark, tmp_path, dataset).collect()))
                for dataset in SOURCE_SCHEMAS
            }
        )
    assert current_snapshot(tmp_path).run_id == "run_2"
    assert results[0] == results[1]


def test_failed_run_keeps_the_previous_snapshot(spark, fixture_bronze, tmp_path, monkeypatch):
    build_silver(spark, fixture_bronze, tmp_path, RULES, "run_1", ["batch_001"])

    def drop_a_record(classified, dataset):
        return pipeline_valid_records(classified, dataset).limit(5)

    pipeline_valid_records = pipeline.valid_records
    monkeypatch.setattr(pipeline, "valid_records", drop_a_record)
    with pytest.raises(DataQualityError, match="orders: received 20 records but found 6"):
        build_silver(spark, fixture_bronze, tmp_path, RULES, "run_2")
    assert current_snapshot(tmp_path).run_id == "run_1"
    assert read_silver(spark, tmp_path, "orders").count() == 18


def test_nothing_to_read(spark, tmp_path):
    assert list_batches(tmp_path / "bronze") == []
    with pytest.raises(IngestionError, match="No ingested batches"):
        build_silver(spark, tmp_path / "bronze", tmp_path / "silver", RULES, "run_1")
    with pytest.raises(SnapshotError, match="Nothing has been published"):
        read_silver(spark, tmp_path / "silver", "orders")
