import csv
import dataclasses
import hashlib
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pytest

from reconspark.generators import dataset as dataset_module
from reconspark.generators.dataset import GenerationError, GenerationRequest, generate_dataset
from reconspark.transformations.schemas import EVENT_KEYS, SOURCE_SCHEMAS
from reconspark.utils.configuration import (
    SCENARIOS,
    load_generator_settings,
    load_reconciliation_rules,
)

CONFIG_DIRECTORY = Path(__file__).parents[2] / "configs"
SETTINGS = load_generator_settings(CONFIG_DIRECTORY / "generator.yaml")
RULES = load_reconciliation_rules(CONFIG_DIRECTORY / "reconciliation_rules.yaml")
REQUEST = GenerationRequest(
    rows=300, seed=42, start=datetime(2026, 1, 1, tzinfo=UTC), days=10, batches=2
)


def generate(output: Path, settings=SETTINGS, **changes) -> dict[str, int]:
    return generate_dataset(dataclasses.replace(REQUEST, **changes), settings, RULES, output)


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def source_rows(output: Path, dataset: str) -> list[dict[str, str]]:
    return [
        row
        for path in sorted((output / "landing").glob(f"*/{dataset}.csv"))
        for row in read_csv(path)
    ]


def file_hashes(output: Path) -> dict[str, str]:
    return {
        path.relative_to(output).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(output.rglob("*"))
        if path.is_file()
    }


def only(scenario: str):
    """Settings under which every order follows one scenario."""
    return dataclasses.replace(
        SETTINGS,
        scenario_rates={scenario: 1.0},
        duplicate_event_rate=0.0,
        invalid_record_rate=0.0,
    )


def test_same_seed_produces_identical_files(tmp_path):
    generate(tmp_path / "a")
    generate(tmp_path / "b")
    generate(tmp_path / "c", seed=43)
    assert file_hashes(tmp_path / "a") == file_hashes(tmp_path / "b")
    assert file_hashes(tmp_path / "a") != file_hashes(tmp_path / "c")


def test_batches_partition_the_same_deliveries_by_arrival(tmp_path):
    generate(tmp_path / "one", batches=1)
    generate(tmp_path / "four", batches=4)
    assert len(list((tmp_path / "four" / "landing").iterdir())) == 4
    for dataset in SOURCE_SCHEMAS:
        one, four = (source_rows(tmp_path / name, dataset) for name in ("one", "four"))
        assert Counter(map(str, one)) == Counter(map(str, four))
    # The as-of time of the last batch is the same, so the results must be too.
    final = "expected/as_of_2026-01-11/order_reconciliation.csv"
    assert (tmp_path / "one" / final).read_bytes() == (tmp_path / "four" / final).read_bytes()


def test_every_delivered_row_is_valid_duplicate_or_quarantined(tmp_path):
    counts = generate(tmp_path, rows=3000)
    quarantine = read_csv(tmp_path / "expected" / "quarantine.csv")
    duplicates = read_csv(tmp_path / "expected" / "duplicates.csv")
    assert quarantine and duplicates
    for dataset, key in EVENT_KEYS.items():
        rows = source_rows(tmp_path, dataset)
        assert len(rows) == counts[dataset]
        rejected = {row["event_key"] for row in quarantine if row["dataset"] == dataset}
        rejected_rows = sum(
            int(row["record_count"]) for row in quarantine if row["dataset"] == dataset
        )
        removed = sum(int(row["removed_count"]) for row in duplicates if row["dataset"] == dataset)
        valid = {row[key] for row in rows} - rejected
        assert len(rows) == len(valid) + removed + rejected_rows


def test_default_settings_produce_every_status_and_reason(tmp_path):
    generate(tmp_path, rows=5000)
    statuses = Counter()
    for path in (tmp_path / "expected").glob("as_of_*/*.csv"):
        statuses.update(row["status"] for row in read_csv(path))
    assert set(statuses) == {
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
    reasons = {row["reason_code"] for row in read_csv(tmp_path / "expected" / "quarantine.csv")}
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


@pytest.mark.parametrize(
    ("scenario", "file", "column", "value"),
    [
        ("missing_payment", "order_reconciliation", "status", "MISSING_PAYMENT"),
        ("partial_payment", "order_reconciliation", "status", "PARTIAL_PAYMENT"),
        ("overpayment", "order_reconciliation", "status", "OVERPAYMENT"),
        ("duplicate_charge", "order_reconciliation", "suspected_duplicate_charge", "true"),
        ("split_payment", "order_reconciliation", "status", "MATCHED"),
        ("late_payment", "order_reconciliation", "status", "MATCHED"),
        ("orphan_payment", "orphans", "status", "ORPHAN_PAYMENT"),
        ("refund", "order_reconciliation", "status", "MATCHED"),
        ("excess_refund", "settlement_reconciliation", "refund_exceeds_capture", "true"),
        ("missing_settlement", "settlement_reconciliation", "status", "MISSING_SETTLEMENT"),
        ("settlement_mismatch", "settlement_reconciliation", "status", "SETTLEMENT_MISMATCH"),
        ("late_settlement", "settlement_reconciliation", "status", "MATCHED"),
        ("split_settlement", "settlement_reconciliation", "status", "MATCHED"),
        ("orphan_settlement", "orphans", "status", "ORPHAN_SETTLEMENT"),
    ],
)
def test_scenario_leads_to_its_outcome(tmp_path, scenario, file, column, value):
    # A long period lets nearly all orders pass their payment and settlement deadlines.
    generate(tmp_path, only(scenario), rows=100, days=100, batches=1)
    rows = read_csv(tmp_path / "expected" / "as_of_2026-04-11" / f"{file}.csv")
    assert sum(row[column] == value for row in rows) >= 40


def test_scenario_list_is_covered():
    marker = test_scenario_leads_to_its_outcome.pytestmark[0]
    assert {case[0] for case in marker.args[1]} == set(SCENARIOS)


def test_late_payment_changes_a_missing_payment_to_matched(tmp_path):
    generate(tmp_path, only("late_payment"), rows=200)
    before, after = (
        {
            row["order_id"]: row["status"]
            for row in read_csv(tmp_path / "expected" / run / "order_reconciliation.csv")
        }
        for run in ("as_of_2026-01-10", "as_of_2026-01-11")
    )
    assert ("MISSING_PAYMENT", "MATCHED") in {
        (status, after[order_id]) for order_id, status in before.items()
    }


def test_existing_dataset_is_not_replaced(tmp_path):
    generate(tmp_path)
    before = file_hashes(tmp_path)
    with pytest.raises(GenerationError, match="already exists"):
        generate(tmp_path, seed=43)
    assert file_hashes(tmp_path) == before


def test_interrupted_generation_leaves_no_files(tmp_path, monkeypatch):
    def fail(*_):
        raise OSError("disk full")

    monkeypatch.setattr(dataset_module, "_write_expected", fail)
    with pytest.raises(OSError, match="disk full"):
        generate(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_empty_dataset_has_headers(tmp_path):
    assert generate(tmp_path, rows=0) == {"orders": 0, "payments": 0, "settlements": 0}
    header = (tmp_path / "landing" / "batch_001" / "orders.csv").read_text(encoding="utf-8")
    assert header == ",".join(SOURCE_SCHEMAS["orders"].names) + "\n"


@pytest.mark.parametrize(
    "changes",
    [{"rows": -1}, {"batches": 0}, {"days": 1}, {"start": datetime(2026, 1, 1)}],
)
def test_invalid_requests_are_rejected(changes):
    with pytest.raises(GenerationError):
        dataclasses.replace(REQUEST, **changes)
