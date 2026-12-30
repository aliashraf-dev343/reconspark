"""Functions shared by the integration tests."""

import csv
from datetime import UTC, datetime
from pathlib import Path

from reconspark.ingestion.bronze import ingest_batch
from reconspark.pipelines.gold import read_gold
from reconspark.utils.configuration import load_reconciliation_rules

ROOT = Path(__file__).parents[2]
FIXTURES = ROOT / "tests" / "fixtures"
RULES = load_reconciliation_rules(ROOT / "configs" / "reconciliation_rules.yaml")


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def ingest_all(spark, landing: Path, bronze: Path) -> None:
    for day, source in enumerate(sorted(landing.iterdir()), start=10):
        ingest_batch(spark, source, bronze, source.name, datetime(2026, 1, day, tzinfo=UTC))


def text(value) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def assert_matches_expected(spark, gold: Path, expected: Path, run_id: str | None = None) -> None:
    for name in ("order_reconciliation", "settlement_reconciliation"):
        rows = read_csv(expected / f"{name}.csv")
        columns = list(rows[0])
        actual = read_gold(spark, gold, name, run_id).select(*columns).collect()
        assert sorted(tuple(map(text, row)) for row in actual) == sorted(
            tuple(row.values()) for row in rows
        )
    payments = read_gold(spark, gold, "orphan_payments", run_id).select(
        "payment_id", "order_id", "amount_cents", "status"
    )
    settlements = read_gold(spark, gold, "orphan_settlements", run_id).select(
        "settlement_id", "payment_id", "settled_amount_cents", "status"
    )
    orphans = [*payments.collect(), *settlements.collect()]
    assert sorted(tuple(map(text, row)) for row in orphans) == sorted(
        tuple(row.values()) for row in read_csv(expected / "orphans.csv")
    )
