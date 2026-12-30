"""Writing of a synthetic dataset as source batches with separate expected results."""

import csv
import json
import shutil
import uuid
from bisect import bisect_right
from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from reconspark.generators.expected import (
    ExpectedOrder,
    ExpectedOrphan,
    ExpectedSettlement,
    expected_results,
)
from reconspark.generators.records import (
    DATASET_BY_TYPE,
    Order,
    Payment,
    Settlement,
    format_timestamp,
    to_row,
)
from reconspark.generators.scenarios import Delivery, OrderGroup, OrderGroupFactory
from reconspark.utils.configuration import GeneratorSettings, ReconciliationRules

LANDING_DIRECTORY = "landing"
EXPECTED_DIRECTORY = "expected"

_EXPECTED_FILES = {
    "order_reconciliation": ExpectedOrder._fields,
    "settlement_reconciliation": ExpectedSettlement._fields,
    "orphans": ExpectedOrphan._fields,
}


class GenerationError(RuntimeError):
    """Raised when a synthetic dataset cannot be generated."""


@dataclass(frozen=True)
class GenerationRequest:
    """Size and time span of a synthetic dataset.

    The first batch holds everything delivered before the last `batches - 1`
    days. Each following batch holds the deliveries of one more day.
    """

    rows: int
    seed: int
    start: datetime
    days: int
    batches: int

    def __post_init__(self) -> None:
        if self.rows < 0:
            raise GenerationError("The number of rows must not be negative")
        if self.batches < 1 or self.days < self.batches:
            raise GenerationError("The number of days must be at least the number of batches")
        if self.start.tzinfo is None:
            raise GenerationError("The start time must include a timezone")

    def cutoffs(self) -> list[int]:
        """Return the exclusive end of each batch, as epoch seconds."""
        first = self.days - self.batches + 1
        return [
            int((self.start.astimezone(UTC) + timedelta(days=day)).timestamp())
            for day in range(first, self.days + 1)
        ]


def generate_dataset(
    request: GenerationRequest,
    settings: GeneratorSettings,
    rules: ReconciliationRules,
    output: Path,
) -> dict[str, int]:
    """Write source batches and expected results, and return the delivered row counts.

    Existing datasets are never replaced. Files are written to a staging
    directory first, so an interrupted run leaves no partial dataset.
    """
    targets = [output / LANDING_DIRECTORY, output / EXPECTED_DIRECTORY]
    existing = [str(target) for target in targets if target.exists()]
    if existing:
        raise GenerationError(
            f"A dataset already exists at {', '.join(existing)}. "
            "Choose another data directory or remove it first."
        )
    staging = output / f".generate-{uuid.uuid4().hex}"
    staging.mkdir(parents=True)
    try:
        counts = _write_dataset(request, settings, rules, staging)
        for target in targets:
            (staging / target.name).rename(target)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return counts


def _write_dataset(
    request: GenerationRequest,
    settings: GeneratorSettings,
    rules: ReconciliationRules,
    root: Path,
) -> dict[str, int]:
    cutoffs = request.cutoffs()
    batch_ids = [f"batch_{number:03d}" for number in range(1, len(cutoffs) + 1)]
    factory = OrderGroupFactory(
        request.seed, int(request.start.timestamp()), cutoffs[-1], settings, rules
    )
    counts: Counter[str] = Counter()

    with ExitStack() as files:

        def open_csv(path: Path, columns: tuple[str, ...]) -> Any:
            path.parent.mkdir(parents=True, exist_ok=True)
            file = files.enter_context(path.open("w", encoding="utf-8", newline=""))
            writer = csv.writer(file, lineterminator="\n")
            writer.writerow(columns)
            return writer

        landing = root / LANDING_DIRECTORY
        expected = root / EXPECTED_DIRECTORY
        sources = {
            (batch_id, dataset): open_csv(
                landing / batch_id / f"{dataset}.csv", record_type._fields
            )
            for batch_id in batch_ids
            for record_type, dataset in DATASET_BY_TYPE.items()
        }
        results = [
            {
                name: open_csv(expected / as_of_directory(cutoff) / f"{name}.csv", columns)
                for name, columns in _EXPECTED_FILES.items()
            }
            for cutoff in cutoffs
        ]
        quarantine = open_csv(
            expected / "quarantine.csv",
            ("dataset", "batch_id", "event_key", "reason_code", "record_count"),
        )
        duplicates = open_csv(
            expected / "duplicates.csv", ("dataset", "batch_id", "event_key", "removed_count")
        )

        def write_source(arrival_ts: int, dataset: str, row: tuple[str | int, ...]) -> str:
            batch_id = batch_ids[bisect_right(cutoffs, arrival_ts)]
            sources[batch_id, dataset].writerow(row)
            counts[dataset] += 1
            return batch_id

        for number in range(1, request.rows + 1):
            group = factory.create(number)
            for item in group.deliveries:
                write_source(item.arrival_ts, _dataset(item), to_row(item.record))
            for item in group.repeated:
                dataset = _dataset(item)
                batch_id = write_source(item.arrival_ts, dataset, to_row(item.record))
                # The first column of every source identifies the delivered record.
                duplicates.writerow((dataset, batch_id, item.record[0], 1))
            for invalid in group.invalid:
                for row in invalid.rows:
                    batch_id = write_source(invalid.arrival_ts, invalid.dataset, row)
                quarantine.writerow(
                    (
                        invalid.dataset,
                        batch_id,
                        invalid.event_key,
                        invalid.reason_code,
                        len(invalid.rows),
                    )
                )
            for cutoff, writers in zip(cutoffs, results, strict=True):
                _write_expected(group, cutoff, rules, writers)

    description = {
        "synthetic": True,
        "rows": request.rows,
        "seed": request.seed,
        "start": format_timestamp(int(request.start.timestamp())),
        "days": request.days,
        "batches": {
            batch_id: format_timestamp(cutoff)
            for batch_id, cutoff in zip(batch_ids, cutoffs, strict=True)
        },
        "delivered_rows": dict(sorted(counts.items())),
        "settings": vars(settings) | {"scenario_rates": dict(settings.scenario_rates)},
        "rule_version": rules.rule_version,
    }
    (expected / "dataset.json").write_text(
        json.dumps(description, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    return {dataset: counts[dataset] for dataset in DATASET_BY_TYPE.values()}


def as_of_directory(epoch_seconds: int) -> str:
    """Name the directory of the expected results for one as-of time."""
    return f"as_of_{format_timestamp(epoch_seconds)[:10]}"


def _dataset(delivery: Delivery) -> str:
    return DATASET_BY_TYPE[type(delivery.record)]


def _write_expected(
    group: OrderGroup, cutoff: int, rules: ReconciliationRules, writers: dict[str, Any]
) -> None:
    delivered = [item.record for item in group.deliveries if item.arrival_ts < cutoff]
    results = expected_results(
        [record for record in delivered if isinstance(record, Order)],
        [record for record in delivered if isinstance(record, Payment)],
        [record for record in delivered if isinstance(record, Settlement)],
        cutoff,
        rules,
    )
    writers["order_reconciliation"].writerows(results.orders)
    writers["settlement_reconciliation"].writerows(results.settlements)
    writers["orphans"].writerows(results.orphans)
