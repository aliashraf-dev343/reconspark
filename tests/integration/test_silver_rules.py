"""Checks of single validation rules on small hand-written inputs."""

import json
from datetime import UTC, datetime

import pytest

from reconspark.transformations.schemas import (
    PAYMENTS_SCHEMA,
    SETTLEMENTS_SCHEMA,
    bronze_schema,
)
from reconspark.transformations.silver import classify_records
from reconspark.utils.configuration import ReconciliationRules

RULES = ReconciliationRules("test", "USD", 24, {"Stripe": 48, "PayPal": 72})
FIRST = datetime(2026, 1, 10, tzinfo=UTC)
SECOND = datetime(2026, 1, 11, tzinfo=UTC)
PAYMENT = {
    "order_id": "O1",
    "provider": "Stripe",
    "event_type": "capture",
    "amount_cents": "1000",
    "fee_cents": "30",
    "event_ts": "2026-01-05T10:00:00Z",
    "original_payment_id": None,
    "currency": "USD",
}


def payment(number: int | str, **changes) -> dict:
    return {"event_id": f"E{number}", "payment_id": f"P{number}"} | PAYMENT | changes


def refund(number: int | str, original: str | None, **changes) -> dict:
    return payment(number, event_type="refund", original_payment_id=original, **changes)


@pytest.fixture
def classify(spark, tmp_path):
    def run(dataset, schema, rows, batches=None):
        batches = batches or [("batch_001", FIRST)] * len(rows)
        records = [
            {name: value for name, value in row.items() if value is not None}
            | {
                "ingestion_ts": ingestion_ts.isoformat(),
                "batch_id": batch_id,
                "source_file": f"{dataset}.csv",
            }
            for row, (batch_id, ingestion_ts) in zip(rows, batches, strict=True)
        ]
        # Reading a file avoids Python workers, which are slow to start on Windows.
        path = tmp_path / "records.json"
        path.write_text("\n".join(map(json.dumps, records)), encoding="utf-8")
        # Another name, because the JSON reader gives _corrupt_record a meaning of its own.
        bronze = spark.read.json(
            str(path), schema=bronze_schema(schema), columnNameOfCorruptRecord="unused"
        )
        return classify_records(bronze, dataset, RULES).collect()

    return run


def reasons(classify, rows) -> dict[str, list[str]]:
    result = classify("payments", PAYMENTS_SCHEMA, rows)
    assert len(result) == len(rows)
    return {row["event_key"]: row["reason_codes"] for row in result}


def test_rules_for_single_records(classify):
    cases = {
        "valid": (payment("valid"), []),
        "zero": (payment("zero", amount_cents="0"), []),
        "largest": (payment("largest", amount_cents=str(2**63 - 1)), []),
        "offset": (payment("offset", event_ts="2026-01-05T12:00:00.5+02:00"), []),
        "overflow": (payment("overflow", amount_cents=str(2**63)), ["INVALID_AMOUNT"]),
        "negative": (payment("negative", amount_cents="-1"), ["INVALID_AMOUNT"]),
        "negative_fee": (payment("negative_fee", fee_cents="-1"), ["INVALID_AMOUNT"]),
        "decimal": (payment("decimal", amount_cents="10.0"), ["INVALID_AMOUNT"]),
        "exponent": (payment("exponent", amount_cents="1e3"), ["INVALID_AMOUNT"]),
        "no_amount": (payment("no_amount", amount_cents=None), ["INVALID_SCHEMA"]),
        "blank_order": (payment("blank_order", order_id="  "), ["MISSING_ORDER_ID"]),
        "no_payment": (payment("no_payment", payment_id=None), ["INVALID_SCHEMA"]),
        "event_type": (payment("event_type", event_type="Capture"), ["INVALID_SCHEMA"]),
        "currency": (payment("currency", currency="EUR"), ["INVALID_CURRENCY"]),
        "provider": (payment("provider", provider="stripe"), ["UNKNOWN_PROVIDER"]),
        "no_offset": (
            payment("no_offset", event_ts="2026-01-05T10:00:00"),
            ["INVALID_TIMESTAMP"],
        ),
        "date_only": (payment("date_only", event_ts="2026-01-05"), ["INVALID_TIMESTAMP"]),
        "no_such_day": (
            payment("no_such_day", event_ts="2026-02-30T10:00:00Z"),
            ["INVALID_TIMESTAMP"],
        ),
        "capture_with_reference": (
            payment("capture_with_reference", original_payment_id="Pvalid"),
            ["INVALID_REFUND_REFERENCE"],
        ),
        "several": (
            payment("several", order_id=None, amount_cents="x", currency="EUR"),
            ["MISSING_ORDER_ID", "INVALID_AMOUNT", "INVALID_CURRENCY"],
        ),
        "malformed": (
            {"event_id": "Emalformed", "_corrupt_record": "Emalformed"},
            ["INVALID_SCHEMA"],
        ),
    }
    actual = reasons(classify, [row for row, _ in cases.values()])
    assert actual == {f"E{name}": expected for name, (_, expected) in cases.items()}


def test_refund_references(classify):
    rows = [
        payment(1),
        refund("ok", "P1"),
        refund("pending", "P404"),
        refund("blank", None),
        refund("other_order", "P1", order_id="O2"),
        refund("of_refund", "Pok"),
        refund("of_itself", "Pof_itself"),
    ]
    assert reasons(classify, rows) == {
        "E1": [],
        "Eok": [],
        "Epending": [],
        "Eblank": ["INVALID_REFUND_REFERENCE"],
        "Eother_order": ["INVALID_REFUND_REFERENCE"],
        "Eof_refund": ["INVALID_REFUND_REFERENCE"],
        "Eof_itself": ["INVALID_REFUND_REFERENCE"],
    }


def test_repeated_event_keeps_the_first_delivery(classify):
    rows = [payment(1), payment(1), payment(1)]
    batches = [("batch_002", SECOND), ("batch_001", FIRST), ("batch_001", FIRST)]
    result = classify("payments", PAYMENTS_SCHEMA, rows, batches)
    outcomes = sorted((row["batch_id"], row["outcome"]) for row in result)
    assert outcomes == [
        ("batch_001", "duplicate"),
        ("batch_001", "valid"),
        ("batch_002", "duplicate"),
    ]


def test_conflicting_event_rejects_every_version(classify):
    rows = [payment(1), payment(1), payment(1, amount_cents="999"), payment(2, amount_cents="x")]
    rows.append(payment(2))
    result = classify("payments", PAYMENTS_SCHEMA, rows)
    assert sorted((row["event_key"], *row["reason_codes"]) for row in result) == [
        ("E1", "CONFLICTING_EVENT_ID"),
        ("E1", "CONFLICTING_EVENT_ID"),
        ("E1", "CONFLICTING_EVENT_ID"),
        ("E2", "CONFLICTING_EVENT_ID"),
        ("E2", "INVALID_AMOUNT", "CONFLICTING_EVENT_ID"),
    ]


def test_records_without_event_identifier_do_not_conflict(classify):
    rows = [payment(1, event_id=None), payment(2, event_id=None)]
    result = classify("payments", PAYMENTS_SCHEMA, rows)
    assert [row["reason_codes"] for row in result] == [["INVALID_SCHEMA"]] * 2


def test_shared_payment_identifier(classify):
    rows = [
        payment(1),
        payment("1b", payment_id="P1"),
        # A corrected record may reuse the identifier of a rejected one.
        payment(2, amount_cents="x"),
        payment("2b", payment_id="P2"),
    ]
    assert reasons(classify, rows) == {
        "E1": ["CONFLICTING_PAYMENT_ID"],
        "E1b": ["CONFLICTING_PAYMENT_ID"],
        "E2": ["INVALID_AMOUNT"],
        "E2b": [],
    }


def test_distinct_charges_for_one_order_are_not_duplicates(classify):
    result = classify("payments", PAYMENTS_SCHEMA, [payment(1), payment(2)])
    assert [row["outcome"] for row in result] == ["valid", "valid"]


def test_negative_and_split_settlements_are_valid(classify):
    settlement = {
        "settlement_id": "S1",
        "payment_id": "P1",
        "settled_amount_cents": "-500",
        "settlement_ts": "2026-01-06T10:00:00Z",
        "currency": "USD",
    }
    rows = [{"event_id": "E1"} | settlement, {"event_id": "E2"} | settlement]
    result = classify("settlements", SETTLEMENTS_SCHEMA, rows)
    assert [(row["outcome"], row["settled_amount_cents"]) for row in result] == [
        ("valid", -500)
    ] * 2


@pytest.mark.parametrize("rows", [[], [payment(1)]])
def test_output_has_one_row_per_input_row(classify, rows):
    assert len(classify("payments", PAYMENTS_SCHEMA, rows)) == len(rows)
