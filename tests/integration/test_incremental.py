"""Incremental runs must produce the same results as full runs."""

import csv
import dataclasses
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from helpers import FIXTURES, RULES, assert_matches_expected

from reconspark.ingestion.bronze import ingest_batch
from reconspark.pipelines.gold import GOLD_CONTRACTS, build_gold, read_gold
from reconspark.pipelines.silver import batches_ingested_by, build_silver, read_silver
from reconspark.storage.snapshots import SnapshotError, current_snapshot, load_snapshot
from reconspark.transformations.schemas import SOURCE_SCHEMAS

JANUARY_10 = datetime(2026, 1, 10, tzinfo=UTC)
JANUARY_11 = datetime(2026, 1, 11, tzinfo=UTC)


def build_in_two_steps(spark, bronze: Path, root: Path):
    """Reconcile the first batch, then add the second one incrementally."""
    build_silver(spark, bronze, root / "silver", RULES, "run_1", ["batch_001"])
    build_gold(spark, root / "silver", root / "gold", RULES, "run_1", JANUARY_10)
    build_silver(spark, bronze, root / "silver", RULES, "run_2")
    return build_gold(
        spark, root / "silver", root / "gold", RULES, "run_2", JANUARY_11, incremental=True
    )


def test_fixtures_produce_the_hand_written_results(spark, fixture_bronze, tmp_path):
    snapshot = build_in_two_steps(spark, fixture_bronze, tmp_path)
    assert_matches_expected(spark, tmp_path / "gold", FIXTURES / "expected" / "as_of_2026-01-11")
    # Orders: ORD-016 and ORD-018 (late payments), ORD-901 (late order), ORD-010 (pending).
    # Families: PAY-016, PAY-017, PAY-018 with REF-018, PAY-009 and PAY-012 with REF-012.
    assert snapshot.counts["recalculated"] == {"orders": 4, "payment_families": 5}


def test_generated_data_produces_the_generated_results(spark, generated, tmp_path):
    snapshot = build_in_two_steps(spark, generated / "bronze", tmp_path)
    assert_matches_expected(spark, tmp_path / "gold", generated / "expected" / "as_of_2026-01-11")
    total = sum(snapshot.counts["order_reconciliation"].values())
    assert 0 < snapshot.counts["recalculated"]["orders"] < total / 4


def write_random_batch(directory: Path, rng: random.Random, rows: int) -> None:
    """Write records that collide often, because their identifiers come from small pools."""

    def timestamp() -> str:
        moment = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=rng.randrange(24 * 9))
        return moment.strftime("%Y-%m-%dT%H:%M:%SZ")

    def payment() -> list[str]:
        # The contents mostly depend on the event, so that repeated deliveries also occur.
        event = rng.randrange(rows)
        fixed = random.Random(event if rng.random() < 0.9 else rng.random())
        refund = fixed.random() < 0.35
        moment = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=fixed.randrange(24 * 9))
        return [
            f"E{event}",
            f"P{fixed.randrange(rows)}",
            f"O{fixed.randrange(rows // 5)}",
            fixed.choice(["Stripe", "PayPal"]),
            "refund" if refund else "capture",
            str(fixed.choice([100, 200, 300])),
            "10",
            moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
            f"P{fixed.randrange(rows)}" if refund else "",
            "USD",
        ]

    def settlement() -> list[str]:
        amount = rng.choice([90, 190, 290, -110, -210])
        return [
            f"S{rng.randrange(rows * 2)}",
            f"T{rng.randrange(rows)}",
            f"P{rng.randrange(rows)}",
            str(amount),
            timestamp(),
            "USD",
        ]

    orders = [
        [f"O{number}", "C1", timestamp(), str(rng.choice([100, 200, 400])), "USD"]
        for number in rng.sample(range(rows // 5), rows // 10)
    ]
    directory.mkdir(parents=True)
    for dataset, records in {
        "orders": orders,
        "payments": [payment() for _ in range(rows)],
        "settlements": [settlement() for _ in range(rows // 2)],
    }.items():
        path = directory / f"{dataset}.csv"
        with path.open("w", encoding="utf-8", newline="") as file:
            csv.writer(file).writerows([SOURCE_SCHEMAS[dataset].names, *records])


def results(spark, gold: Path) -> dict[str, list[str]]:
    return {
        name: sorted(map(str, read_gold(spark, gold, name).drop("run_id").collect()))
        for name in GOLD_CONTRACTS
    }


def test_colliding_records_give_the_same_results_as_a_full_run(spark, tmp_path):
    rng = random.Random(7)
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"
    # The last batch has the earliest ingestion time, which changes the first delivery of events.
    steps = [(5, datetime(2026, 1, 6, tzinfo=UTC)), (6, JANUARY_10), (1, JANUARY_11)]
    removed_events = 0
    known_events: set[str] = set()
    for number, (ingestion_day, as_of) in enumerate(steps, start=1):
        batch_id, run_id = f"batch_{number:03d}", f"run_{number}"
        write_random_batch(tmp_path / batch_id, rng, rows=80)
        ingestion_ts = datetime(2026, 1, ingestion_day, tzinfo=UTC)
        ingest_batch(spark, tmp_path / batch_id, bronze, batch_id, ingestion_ts)
        build_silver(spark, bronze, silver, RULES, run_id)
        events = {row["event_id"] for row in read_silver(spark, silver, "payments").collect()}
        removed_events += len(known_events - events)
        known_events = events

        build_gold(spark, silver, tmp_path / "steps", RULES, run_id, as_of, incremental=number > 1)
        if number > 1:
            build_gold(spark, silver, tmp_path / "full", RULES, run_id, as_of)
            assert results(spark, tmp_path / "steps") == results(spark, tmp_path / "full")
    # Otherwise the test would not cover records that later deliveries invalidate.
    assert removed_events > 0


def test_impossible_incremental_runs_are_rejected(spark, fixture_bronze, tmp_path):
    silver, gold = tmp_path / "silver", tmp_path / "gold"

    def incremental(rules=RULES, as_of=JANUARY_10):
        build_gold(spark, silver, gold, rules, "run_2", as_of, incremental=True)

    build_silver(spark, fixture_bronze, silver, RULES, "run_1")
    with pytest.raises(SnapshotError, match="there is no previous run"):
        incremental()
    build_gold(spark, silver, gold, RULES, "run_1", JANUARY_10)
    with pytest.raises(SnapshotError, match="previous run is as of 2026-01-10"):
        incremental(as_of=JANUARY_10 - timedelta(seconds=1))

    # The version was not increased, but the changed rules are still noticed.
    changed_rules = dataclasses.replace(RULES, payment_grace_period_hours=1)
    build_silver(spark, fixture_bronze, silver, changed_rules, "run_2")
    with pytest.raises(SnapshotError, match="rules have changed"):
        incremental(changed_rules)
    assert current_snapshot(gold).run_id == "run_1"


def test_backfill_reproduces_a_past_state_without_publishing_it(spark, fixture_bronze, tmp_path):
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    build_silver(spark, fixture_bronze, silver, RULES, "current")
    build_gold(spark, silver, gold, RULES, "current", JANUARY_11)

    # The second batch was ingested on January 11.
    batch_ids = batches_ingested_by(fixture_bronze, JANUARY_10)
    assert batch_ids == ["batch_001"]
    build_silver(spark, fixture_bronze, silver, RULES, "past", batch_ids, publish=False)
    build_gold(spark, silver, gold, RULES, "past", JANUARY_10, silver_run_id="past", publish=False)
    assert (current_snapshot(silver).run_id, current_snapshot(gold).run_id) == (
        "current",
        "current",
    )
    assert load_snapshot(gold, "past").batch_ids == ("batch_001",)
    assert_matches_expected(spark, gold, FIXTURES / "expected" / "as_of_2026-01-10", "past")
