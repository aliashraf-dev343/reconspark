"""Recalculation of only those results that can differ from the previous run.

A result can change for two reasons: a record it depends on was added or
removed, or its deadline has passed. Records are removed when a new delivery
conflicts with them, so comparing the known records of both runs is necessary;
looking only at new batches would miss such cases.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from reconspark.reconciliation.orders import (
    OrderStatus,
    find_orphan_payments,
    reconcile_orders,
)
from reconspark.reconciliation.schemas import RUN_COLUMNS
from reconspark.reconciliation.settlements import (
    SettlementStatus,
    find_orphan_settlements,
    reconcile_settlements,
)
from reconspark.transformations.schemas import EVENT_KEYS
from reconspark.utils.configuration import ReconciliationRules


@dataclass(frozen=True)
class AffectedKeys:
    """Identifiers whose results must be recalculated. Each frame has distinct rows."""

    order_ids: DataFrame
    # A family is a capture with its refunds. Refund checks need the complete family.
    families: DataFrame
    # Payments that were added or removed, or whose settlements were.
    payment_ids: DataFrame

    def persist(self) -> None:
        """Keep the keys in memory, because every result uses them several times."""
        for keys in (self.order_ids, self.families, self.payment_ids):
            keys.persist()

    def unpersist(self) -> None:
        """Release the memory."""
        for keys in (self.order_ids, self.families, self.payment_ids):
            keys.unpersist()


def find_affected_keys(
    known_before: Mapping[str, DataFrame],
    known: Mapping[str, DataFrame],
    previous: Mapping[str, DataFrame],
) -> AffectedKeys:
    """Compare the records known to both runs and add results that were still pending."""
    changed = {
        name: _changed_records(known_before[name], known[name], key)
        for name, key in EVENT_KEYS.items()
    }
    pending_orders = previous["order_reconciliation"].where(
        F.col("status") == OrderStatus.PENDING_PAYMENT.value
    )
    pending_payments = previous["settlement_reconciliation"].where(
        F.col("status") == SettlementStatus.PENDING_SETTLEMENT.value
    )
    order_ids = _distinct("order_id", changed["orders"], changed["payments"], pending_orders)
    payment_ids = _distinct("payment_id", changed["payments"], changed["settlements"])
    to_look_up = _distinct("payment_id", changed["settlements"], pending_payments)
    families = _distinct(
        "family_id",
        _with_family(changed["payments"]),
        _with_family(known["payments"].join(to_look_up, "payment_id", "left_semi")),
    )
    return AffectedKeys(order_ids, families, payment_ids)


def reconcile_affected(
    spark: SparkSession,
    known: Mapping[str, DataFrame],
    previous: Mapping[str, DataFrame],
    affected: AffectedKeys,
    as_of: datetime,
    rules: ReconciliationRules,
) -> dict[str, DataFrame]:
    """Recalculate affected results and combine them with the unaffected previous ones."""
    orders = known["orders"].join(affected.order_ids, "order_id", "left_semi")
    order_payments = known["payments"].join(affected.order_ids, "order_id", "left_semi")
    family_payments = _with_family(known["payments"]).join(
        affected.families, "family_id", "left_semi"
    )
    family_settlements = known["settlements"].join(
        family_payments.select("payment_id"), "payment_id", "left_semi"
    )
    changed_settlements = known["settlements"].join(affected.payment_ids, "payment_id", "left_semi")
    recalculated = {
        "order_reconciliation": reconcile_orders(orders, order_payments, as_of, rules),
        "settlement_reconciliation": reconcile_settlements(
            spark, family_payments, family_settlements, as_of, rules
        ),
        "orphan_payments": find_orphan_payments(orders, order_payments),
        "orphan_settlements": find_orphan_settlements(known["payments"], changed_settlements),
    }
    unaffected = {
        "order_reconciliation": previous["order_reconciliation"].join(
            affected.order_ids, "order_id", "left_anti"
        ),
        "settlement_reconciliation": _with_family(previous["settlement_reconciliation"])
        .join(affected.families, "family_id", "left_anti")
        .drop("family_id"),
        "orphan_payments": previous["orphan_payments"].join(
            affected.order_ids, "order_id", "left_anti"
        ),
        "orphan_settlements": previous["orphan_settlements"].join(
            affected.payment_ids, "payment_id", "left_anti"
        ),
    }
    return {
        # The run columns are added again for all rows, which now belong to the new run.
        name: records.unionByName(unaffected[name].drop(*RUN_COLUMNS))
        for name, records in recalculated.items()
    }


def _changed_records(before: DataFrame, after: DataFrame, key: str) -> DataFrame:
    """Return records known to only one of two runs.

    Valid records with the same event key have the same contents. The batch is
    compared as well, because the results name the batch of each record.
    """
    identity = [key, "batch_id"]
    removed = before.join(after.select(*identity), identity, "left_anti")
    added = after.join(before.select(*identity), identity, "left_anti")
    return removed.unionByName(added)


def _with_family(payments: DataFrame) -> DataFrame:
    return payments.withColumn("family_id", F.coalesce("original_payment_id", "payment_id"))


def _distinct(column: str, *frames: DataFrame) -> DataFrame:
    keys = frames[0].select(column)
    for frame in frames[1:]:
        keys = keys.union(frame.select(column))
    return keys.distinct()
