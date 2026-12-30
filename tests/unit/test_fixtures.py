"""Consistency checks between the input fixtures and the hand-written expected results.

Amounts are recomputed from the inputs, so an arithmetic mistake in an expected
file is found before the reconciliation engine is tested against it.
"""

import csv
from collections import Counter, defaultdict
from pathlib import Path

import pytest

from reconspark.transformations.schemas import EVENT_KEYS, SOURCE_SCHEMAS

FIXTURES = Path(__file__).parents[1] / "fixtures"
RUNS = {
    "as_of_2026-01-10": ["batch_001"],
    "as_of_2026-01-11": ["batch_001", "batch_002"],
}


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def valid_records(dataset: str, batches: list[str]) -> list[dict[str, str]]:
    """Return records that are not quarantined, keeping one copy of each event."""
    key = EVENT_KEYS[dataset]
    quarantined = {
        row["event_key"]
        for row in read_csv(FIXTURES / "expected" / "quarantine.csv")
        if row["dataset"] == dataset
    }
    records = {
        row[key]: row
        for batch in batches
        for row in read_csv(FIXTURES / "input" / batch / f"{dataset}.csv")
        if row[key] not in quarantined
    }
    return list(records.values())


@pytest.fixture(params=RUNS)
def run(request):
    return request.param


@pytest.mark.parametrize("batch", ["batch_001", "batch_002"])
@pytest.mark.parametrize("dataset", SOURCE_SCHEMAS)
def test_headers_match_the_contracts(batch, dataset):
    path = FIXTURES / "input" / batch / f"{dataset}.csv"
    header = path.read_text(encoding="utf-8").splitlines()[0]
    assert header.split(",") == SOURCE_SCHEMAS[dataset].names


def test_expected_order_amounts_follow_from_the_inputs(run):
    captured, refunded = defaultdict(int), defaultdict(int)
    for payment in valid_records("payments", RUNS[run]):
        totals = captured if payment["event_type"] == "capture" else refunded
        totals[payment["order_id"]] += int(payment["amount_cents"])
    recomputed = {
        order["order_id"]: (
            int(order["expected_amount_cents"]),
            captured[order["order_id"]],
            refunded[order["order_id"]],
            int(order["expected_amount_cents"]) - captured[order["order_id"]],
        )
        for order in valid_records("orders", RUNS[run])
    }
    expected = {
        row["order_id"]: (
            int(row["expected_amount_cents"]),
            int(row["captured_amount_cents"]),
            int(row["refunded_amount_cents"]),
            int(row["payment_variance_cents"]),
        )
        for row in read_csv(FIXTURES / "expected" / run / "order_reconciliation.csv")
    }
    assert expected == recomputed


def test_expected_settlement_amounts_follow_from_the_inputs(run):
    settled = defaultdict(int)
    for settlement in valid_records("settlements", RUNS[run]):
        settled[settlement["payment_id"]] += int(settlement["settled_amount_cents"])
    recomputed = {}
    for payment in valid_records("payments", RUNS[run]):
        sign = -1 if payment["event_type"] == "refund" else 1
        signed, fee = sign * int(payment["amount_cents"]), int(payment["fee_cents"])
        actual = settled[payment["payment_id"]]
        recomputed[payment["payment_id"]] = (
            signed,
            fee,
            signed - fee,
            actual,
            signed - fee - actual,
        )
    expected = {
        row["payment_id"]: (
            int(row["signed_amount_cents"]),
            int(row["fee_cents"]),
            int(row["expected_settlement_cents"]),
            int(row["actual_settlement_cents"]),
            int(row["settlement_variance_cents"]),
        )
        for row in read_csv(FIXTURES / "expected" / run / "settlement_reconciliation.csv")
    }
    assert expected == recomputed


def test_expected_orphans_follow_from_the_inputs(run):
    order_ids = {row["order_id"] for row in valid_records("orders", RUNS[run])}
    payments = valid_records("payments", RUNS[run])
    payment_ids = {row["payment_id"] for row in payments}
    recomputed = {
        (row["payment_id"], row["order_id"], row["amount_cents"], "ORPHAN_PAYMENT")
        for row in payments
        if row["order_id"] not in order_ids
    } | {
        (
            row["settlement_id"],
            row["payment_id"],
            row["settled_amount_cents"],
            "ORPHAN_SETTLEMENT",
        )
        for row in valid_records("settlements", RUNS[run])
        if row["payment_id"] not in payment_ids
    }
    expected = {
        tuple(row.values()) for row in read_csv(FIXTURES / "expected" / run / "orphans.csv")
    }
    assert expected == recomputed


def test_every_input_row_is_valid_duplicate_or_quarantined():
    """The three outcomes must account for every delivered row."""
    batches = ["batch_001", "batch_002"]
    outcomes = Counter()
    for row in read_csv(FIXTURES / "expected" / "quarantine.csv"):
        outcomes[row["dataset"]] += int(row["record_count"])
    for row in read_csv(FIXTURES / "expected" / "duplicates.csv"):
        outcomes[row["dataset"]] += int(row["removed_count"])
    for dataset in SOURCE_SCHEMAS:
        delivered = sum(
            len(read_csv(FIXTURES / "input" / batch / f"{dataset}.csv")) for batch in batches
        )
        assert delivered == outcomes[dataset] + len(valid_records(dataset, batches))


def test_fixtures_cover_every_specified_outcome():
    statuses, flags = set(), set()
    for run_name in RUNS:
        for path in (FIXTURES / "expected" / run_name).glob("*.csv"):
            for row in read_csv(path):
                statuses.add(row["status"])
                flags.update(column for column, value in row.items() if value == "true")
    assert statuses == {
        "MATCHED",
        "PENDING_PAYMENT",
        "MISSING_PAYMENT",
        "PARTIAL_PAYMENT",
        "OVERPAYMENT",
        "ORPHAN_PAYMENT",
        "PENDING_SETTLEMENT",
        "MISSING_SETTLEMENT",
        "SETTLEMENT_MISMATCH",
        "ORPHAN_SETTLEMENT",
    }
    assert flags == {
        "suspected_duplicate_charge",
        "refund_exceeds_capture",
        "refund_capture_unresolved",
    }
    reasons = {row["reason_code"] for row in read_csv(FIXTURES / "expected" / "quarantine.csv")}
    assert reasons == {
        "INVALID_SCHEMA",
        "MISSING_ORDER_ID",
        "INVALID_AMOUNT",
        "INVALID_CURRENCY",
        "INVALID_TIMESTAMP",
        "CONFLICTING_EVENT_ID",
        "CONFLICTING_PAYMENT_ID",
        "INVALID_REFUND_REFERENCE",
    }
