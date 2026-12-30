import dataclasses
import shutil
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from helpers import FIXTURES, RULES, assert_matches_expected
from pyspark.sql import functions as F  # noqa: N812

from reconspark.pipelines import gold as pipeline
from reconspark.pipelines.gold import build_gold, read_gold
from reconspark.pipelines.silver import build_silver
from reconspark.reconciliation.orders import order_status
from reconspark.reconciliation.settlements import settlement_status
from reconspark.storage.snapshots import SnapshotError, current_snapshot
from reconspark.validation.data_quality import DataQualityError

JANUARY_10 = datetime(2026, 1, 10, tzinfo=UTC)
JANUARY_11 = datetime(2026, 1, 11, tzinfo=UTC)
RUNS = [("as_of_2026-01-10", JANUARY_10, ["batch_001"]), ("as_of_2026-01-11", JANUARY_11, None)]


@pytest.fixture(scope="module")
def fixture_silver(spark, fixture_bronze, tmp_path_factory) -> Path:
    silver = tmp_path_factory.mktemp("silver_all")
    build_silver(spark, fixture_bronze, silver, RULES, "silver_all")
    return silver


@pytest.fixture(scope="module")
def fixture_gold(spark, fixture_bronze, fixture_silver, tmp_path_factory) -> dict[str, Path]:
    """Published results of the hand-written batches, by as-of time. Tests must not modify them."""
    first_silver = tmp_path_factory.mktemp("silver_first")
    build_silver(spark, fixture_bronze, first_silver, RULES, "silver_first", ["batch_001"])
    published = {}
    for (name, as_of, _), silver in zip(RUNS, (first_silver, fixture_silver), strict=True):
        published[name] = tmp_path_factory.mktemp("gold")
        build_gold(spark, silver, published[name], RULES, "run_1", as_of)
    return published


@pytest.mark.parametrize(("name", "as_of", "batches"), RUNS)
def test_fixtures_produce_the_hand_written_results(spark, fixture_gold, name, as_of, batches):
    snapshot = current_snapshot(fixture_gold[name])
    assert (snapshot.run_id, snapshot.as_of) == ("run_1", as_of)
    assert snapshot.batch_ids == tuple(batches or ["batch_001", "batch_002"])
    assert_matches_expected(spark, fixture_gold[name], FIXTURES / "expected" / name)


@pytest.mark.parametrize(("name", "as_of", "batches"), RUNS)
def test_generated_data_produces_the_generated_results(
    spark, generated, tmp_path, name, as_of, batches
):
    build_silver(spark, generated / "bronze", tmp_path / "silver", RULES, "run_1", batches)
    build_gold(spark, tmp_path / "silver", tmp_path / "gold", RULES, "run_1", as_of)
    assert_matches_expected(spark, tmp_path / "gold", generated / "expected" / name)


def test_metrics_match_a_manual_calculation(spark, fixture_gold):
    gold = fixture_gold["as_of_2026-01-10"]
    daily = {row["metric_date"]: row for row in read_gold(spark, gold, "daily_metrics").collect()}
    day = daily[date(2026, 1, 5)].asDict()
    assert {
        "order_count": 12,
        "expected_amount_cents": 412000,
        "order_captured_amount_cents": 419000,
        "matched_order_count": 8,
        "pending_order_count": 0,
        "discrepant_order_count": 4,
        "payment_exposure_cents": 57000,
        "order_reconciliation_rate": Decimal("0.666667"),
    }.items() <= day.items()
    # ORD-010 is the only order of January 9 that is unpaid, and it is not due yet.
    assert daily[date(2026, 1, 9)]["pending_order_count"] == 1
    # The orphan settlement has no payment, so its settlement date is used.
    assert daily[date(2026, 1, 7)]["orphan_settlement_cents"] == 4200

    providers = {
        row["provider"]: row for row in read_gold(spark, gold, "provider_metrics").collect()
    }
    assert {
        "payment_count": 3,
        "captured_amount_cents": 38500,
        "refunded_amount_cents": 0,
        "fee_cents": 1155,
        "expected_settlement_cents": 37345,
        "actual_settlement_cents": 19885,
        "matched_settlement_count": 2,
        "pending_settlement_count": 1,
        "discrepant_settlement_count": 0,
        "settlement_exposure_cents": 0,
        "pending_settlement_cents": 17460,
        "settlement_reconciliation_rate": Decimal("1.000000"),
    }.items() <= providers["PayPal"].asDict().items()


def test_status_metrics_agree_with_the_other_metrics(spark, fixture_gold):
    gold = fixture_gold["as_of_2026-01-10"]
    rows = [row.asDict() for row in read_gold(spark, gold, "status_metrics").collect()]

    def total(measure, **filters):
        return sum(
            row[measure] for row in rows if all(row[key] == value for key, value in filters.items())
        )

    # The amounts were calculated by hand for the test above.
    day = {"reconciliation": "order", "metric_date": date(2026, 1, 5), "provider": None}
    assert total("record_count", **day) == 12
    assert total("record_count", status="MATCHED", **day) == 8
    assert total("expected_cents", **day) == 412000
    assert total("actual_cents", **day) == 419000
    assert total("absolute_exposure_cents", **day) == 57000
    paypal = {"reconciliation": "settlement", "provider": "PayPal"}
    assert total("record_count", **paypal) == 3
    assert total("captured_amount_cents", **paypal) == 38500
    assert total("expected_cents", **paypal) == 37345
    assert total("actual_cents", **paypal) == 19885
    assert total("absolute_exposure_cents", status="PENDING_SETTLEMENT", **paypal) == 17460


def test_events_after_the_as_of_time_are_left_out_and_counted(spark, fixture_silver, tmp_path):
    as_of = datetime(2026, 1, 9, 7, 30, tzinfo=UTC)
    snapshot = build_gold(spark, fixture_silver, tmp_path, RULES, "run_1", as_of)
    # ORD-010; PAY-015, REF-012 and REF-018; SET-015 and SET-018.
    assert snapshot.counts["after_as_of"] == {"orders": 1, "payments": 3, "settlements": 2}
    orders = read_gold(spark, tmp_path, "order_reconciliation")
    assert orders.where("order_id = 'ORD-010'").count() == 0
    assert orders.where("order_id = 'ORD-015'").first()["status"] == "PENDING_PAYMENT"


def test_results_are_traceable(spark, fixture_gold):
    gold = fixture_gold["as_of_2026-01-11"]
    order = read_gold(spark, gold, "order_reconciliation").where("order_id = 'ORD-011'").first()
    assert order["payment_ids"] == ["PAY-011", "REF-011"]
    assert (order["source_batch_id"], order["source_file"]) == ("batch_001", "orders.csv")
    assert (order["run_id"], order["rule_version"]) == ("run_1", RULES.rule_version)
    payment = (
        read_gold(spark, gold, "settlement_reconciliation").where("payment_id = 'PAY-013B'").first()
    )
    assert payment["settlement_ids"] == ["SET-013B1", "SET-013B2"]
    assert current_snapshot(gold).source_run_id == "silver_all"


@pytest.mark.parametrize(
    ("dataset", "message"),
    [
        ("reconcile_orders", "order count: input 19, result 18"),
        ("find_orphan_settlements", "settled amount"),
    ],
)
def test_unbalanced_results_are_not_published(
    spark, fixture_silver, fixture_gold, tmp_path, monkeypatch, dataset, message
):
    gold = tmp_path / "gold"
    shutil.copytree(fixture_gold["as_of_2026-01-11"], gold)
    original = getattr(pipeline, dataset)

    def lose_a_record(*arguments):
        records = original(*arguments)
        key = records.columns[0]
        return records.where(~F.col(key).isin("ORD-001", "EVT-S903"))

    monkeypatch.setattr(pipeline, dataset, lose_a_record)
    with pytest.raises(DataQualityError, match=message):
        build_gold(spark, fixture_silver, gold, RULES, "run_2", JANUARY_11)
    assert current_snapshot(gold).run_id == "run_1"


def test_unusable_input_is_rejected(spark, fixture_silver, tmp_path):
    with pytest.raises(SnapshotError, match="Nothing has been published"):
        build_gold(spark, tmp_path / "none", tmp_path, RULES, "run_1", JANUARY_11)
    other_rules = dataclasses.replace(RULES, rule_version="2.0.0")
    with pytest.raises(SnapshotError, match="Rebuild the Silver layer first"):
        build_gold(spark, fixture_silver, tmp_path, other_rules, "run_1", JANUARY_11)
    with pytest.raises(SnapshotError, match="timezone"):
        build_gold(spark, fixture_silver, tmp_path, RULES, "run_1", JANUARY_11.replace(tzinfo=None))


def test_status_boundaries(spark):
    order_cases = {
        # variance, captured, seconds between as-of time and deadline
        (0, 100, -1): "MATCHED",
        (0, 0, -1): "MATCHED",
        (-1, 101, 1): "OVERPAYMENT",
        (100, 0, 0): "PENDING_PAYMENT",
        (1, 99, 0): "PENDING_PAYMENT",
        (100, 0, -1): "MISSING_PAYMENT",
        (1, 99, -1): "PARTIAL_PAYMENT",
    }
    settlement_cases = {
        # expected, variance, has allocation, seconds between as-of time and deadline
        (970, 0, True, -1): "MATCHED",
        (970, 970, False, 0): "PENDING_SETTLEMENT",
        (970, 50, True, 0): "PENDING_SETTLEMENT",
        (970, 970, False, -1): "MISSING_SETTLEMENT",
        (970, 50, True, -1): "SETTLEMENT_MISMATCH",
        (970, -1, True, 0): "SETTLEMENT_MISMATCH",
        (-500, -500, False, 0): "PENDING_SETTLEMENT",
        (-500, -500, False, -1): "MISSING_SETTLEMENT",
        (-500, -200, True, 0): "PENDING_SETTLEMENT",
        (-500, 1, True, 0): "SETTLEMENT_MISMATCH",
        (0, -1, True, 0): "SETTLEMENT_MISMATCH",
        (0, 1, True, 0): "SETTLEMENT_MISMATCH",
    }

    def evaluate(cases, columns, status):
        values = ", ".join(str(case) for case in cases)
        frame = spark.sql(f"SELECT * FROM VALUES {values} AS cases({columns})")
        return {tuple(row)[:-1]: row[-1] for row in frame.withColumn("status", status).collect()}

    deadline, as_of = F.col("remaining"), F.lit(0)
    assert (
        evaluate(
            order_cases,
            "variance, captured, remaining",
            order_status(F.col("variance"), F.col("captured"), deadline, as_of),
        )
        == order_cases
    )
    assert (
        evaluate(
            settlement_cases,
            "expected, variance, allocated, remaining",
            settlement_status(
                F.col("expected"), F.col("variance"), F.col("allocated"), deadline, as_of
            ),
        )
        == settlement_cases
    )
