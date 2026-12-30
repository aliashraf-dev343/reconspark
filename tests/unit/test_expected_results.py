"""Checks the test oracle against the independently hand-written fixtures."""

import csv
from datetime import datetime
from pathlib import Path

import pytest

from reconspark.generators.expected import expected_results
from reconspark.generators.records import DATASET_BY_TYPE, Order, Payment, Settlement
from reconspark.transformations.schemas import EVENT_KEYS, SOURCE_SCHEMAS
from reconspark.utils.configuration import load_reconciliation_rules

ROOT = Path(__file__).parents[2]
FIXTURES = ROOT / "tests" / "fixtures"
RULES = load_reconciliation_rules(ROOT / "configs" / "reconciliation_rules.yaml")


def epoch(text: str) -> int:
    return int(datetime.fromisoformat(text).timestamp())


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def load_records(record_type: type, batches: list[str]) -> list:
    dataset = DATASET_BY_TYPE[record_type]
    key = EVENT_KEYS[dataset]
    quarantined = {
        row["event_key"]
        for row in read_csv(FIXTURES / "expected" / "quarantine.csv")
        if row["dataset"] == dataset
    }
    unique = {}
    for batch in batches:
        for row in read_csv(FIXTURES / "input" / batch / f"{dataset}.csv"):
            if row[key] not in quarantined:
                unique[row[key]] = record_type(
                    **{
                        name: int(value)
                        if name.endswith("_cents")
                        else epoch(value)
                        if name.endswith("_ts")
                        else value
                        for name, value in row.items()
                    }
                )
    return list(unique.values())


@pytest.mark.parametrize(
    ("as_of", "batches"),
    [("2026-01-10", ["batch_001"]), ("2026-01-11", ["batch_001", "batch_002"])],
)
def test_oracle_reproduces_the_hand_written_results(as_of, batches):
    results = expected_results(
        load_records(Order, batches),
        load_records(Payment, batches),
        load_records(Settlement, batches),
        epoch(f"{as_of}T00:00:00Z"),
        RULES,
    )
    for name, rows in (
        ("order_reconciliation", results.orders),
        ("settlement_reconciliation", results.settlements),
        ("orphans", results.orphans),
    ):
        expected = read_csv(FIXTURES / "expected" / f"as_of_{as_of}" / f"{name}.csv")
        actual = [{key: str(value) for key, value in row._asdict().items()} for row in rows]
        first = next(iter(expected[0]))
        assert sorted(actual, key=lambda row: row[first]) == sorted(
            expected, key=lambda row: row[first]
        )


@pytest.mark.parametrize(
    ("seconds_after_deadline", "order_status", "settlement_status"),
    [(0, "PENDING_PAYMENT", "PENDING_SETTLEMENT"), (1, "MISSING_PAYMENT", "MISSING_SETTLEMENT")],
)
def test_deadlines_are_inclusive(seconds_after_deadline, order_status, settlement_status):
    ordered_at = epoch("2026-01-01T00:00:00Z")
    order = Order("O1", "C1", ordered_at, 1000, "USD")
    orders = expected_results(
        [order], [], [], ordered_at + 24 * 3600 + seconds_after_deadline, RULES
    ).orders
    assert [row.status for row in orders] == [order_status]

    payment = Payment("E1", "P1", "O1", "Stripe", "capture", 1000, 59, ordered_at, "", "USD")
    settlements = expected_results(
        [order], [payment], [], ordered_at + 48 * 3600 + seconds_after_deadline, RULES
    ).settlements
    assert [row.status for row in settlements] == [settlement_status]


@pytest.mark.parametrize("record_type", DATASET_BY_TYPE)
def test_generated_records_match_the_contracts(record_type):
    assert list(record_type._fields) == SOURCE_SCHEMAS[DATASET_BY_TYPE[record_type]].names
