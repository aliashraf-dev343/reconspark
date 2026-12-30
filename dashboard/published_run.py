"""Read access to the published Gold run for the dashboard.

The dashboard never starts Spark. It reads small metric tables completely and
detail records only through filters and a row limit.
"""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from reconspark.storage.snapshots import Snapshot, current_snapshot, run_directory

ROW_LIMIT = 500


@dataclass(frozen=True)
class DetailView:
    """How the records of one Gold dataset are filtered and ranked."""

    date_column: str
    rank_column: str
    id_column: str
    has_provider: bool


DETAIL_VIEWS = {
    "order_reconciliation": DetailView("order_date", "absolute_exposure_cents", "order_id", False),
    "settlement_reconciliation": DetailView(
        "payment_date", "absolute_exposure_cents", "payment_id", True
    ),
    "orphan_payments": DetailView("payment_date", "amount_cents", "payment_id", True),
    "orphan_settlements": DetailView("settlement_date", "settled_amount_cents", "event_id", False),
}


class PublishedRun:
    """The Gold run that was published when this object was created.

    All reads use the same run, even if another run is published in the meantime.
    """

    def __init__(self, gold: Path, snapshot: Snapshot) -> None:
        self.snapshot = snapshot
        self._directory = run_directory(gold, snapshot.run_id)

    @classmethod
    def current(cls, gold: Path) -> "PublishedRun | None":
        snapshot = current_snapshot(gold)
        return cls(gold, snapshot) if snapshot else None

    def metrics(self, name: str) -> pd.DataFrame:
        """Read a metric table. These tables have a few rows per date."""
        return self._dataset(name).to_table().to_pandas()

    def details(
        self,
        name: str,
        dates: tuple[date, date],
        statuses: list[str] | None = None,
        providers: list[str] | None = None,
        order_id: str = "",
        payment_id: str = "",
        limit: int = ROW_LIMIT,
    ) -> tuple[pd.DataFrame, int]:
        """Return the matching records with the largest amounts, and the number of matches."""
        view = DETAIL_VIEWS[name]
        records = self._dataset(name)
        columns = records.schema.names
        condition = (pc.field(view.date_column) >= dates[0]) & (
            pc.field(view.date_column) <= dates[1]
        )
        if statuses is not None:
            condition &= pc.field("status").isin(statuses)
        if providers is not None and view.has_provider:
            condition &= pc.field("provider").isin(providers)
        if order_id and "order_id" in columns:
            condition &= pc.field("order_id") == order_id
        if payment_id and "payment_id" in columns:
            condition &= pc.field("payment_id") == payment_id
        elif payment_id:
            condition &= pc.field("order_id").isin(self._orders_of_payment(payment_id))
        return _largest(records.scanner(filter=condition), view, limit)

    def _orders_of_payment(self, payment_id: str) -> list[str]:
        payments = self._dataset("settlement_reconciliation").to_table(
            columns=["order_id"], filter=pc.field("payment_id") == payment_id
        )
        return payments["order_id"].to_pylist()

    def _dataset(self, name: str) -> ds.Dataset:
        return ds.dataset(self._directory / name, format="parquet")


def _largest(scanner: ds.Scanner, view: DetailView, limit: int) -> tuple[pd.DataFrame, int]:
    """Keep only the largest rows while reading, so memory use does not grow with the data."""
    order = [(view.rank_column, "descending"), (view.id_column, "ascending")]
    largest = scanner.projected_schema.empty_table()
    matches = 0
    for batch in scanner.to_batches():
        matches += batch.num_rows
        candidates = pa.concat_tables([largest, pa.Table.from_batches([batch])])
        largest = candidates.take(pc.select_k_unstable(candidates, limit, sort_keys=order))
    return largest.to_pandas(), matches
