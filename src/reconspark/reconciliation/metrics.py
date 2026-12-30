"""Aggregated metrics derived from the reconciliation results.

Amounts and counts can be added up across dates. Rates cannot; they must be
recalculated from the counts.
"""

from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F  # noqa: N812

from reconspark.reconciliation.orders import OrderStatus
from reconspark.reconciliation.schemas import (
    ORDER_METRICS,
    ORPHAN_METRICS,
    RATE_TYPE,
    SETTLEMENT_METRICS,
)
from reconspark.reconciliation.settlements import SettlementStatus


def daily_metrics(
    orders: DataFrame,
    settlements: DataFrame,
    orphan_payments: DataFrame,
    orphan_settlements: DataFrame,
) -> DataFrame:
    """Aggregate by UTC date.

    Orders count on the order date, payments and their settlements on the
    payment date, and orphan settlements on the settlement date.
    """
    parts = [
        orders.groupBy(F.col("order_date").alias("metric_date")).agg(*_order_measures()),
        settlements.groupBy(F.col("payment_date").alias("metric_date")).agg(
            *_settlement_measures()
        ),
        orphan_payments.groupBy(F.col("payment_date").alias("metric_date")).agg(
            F.count(F.lit(1)).alias("orphan_payment_count")
        ),
        orphan_settlements.groupBy(F.col("settlement_date").alias("metric_date")).agg(
            F.count(F.lit(1)).alias("orphan_settlement_count"),
            F.sum("settled_amount_cents").alias("orphan_settlement_cents"),
        ),
    ]
    joined = reduce(lambda left, right: left.join(right, "metric_date", "full"), parts)
    measures = [field.name for field in (*ORDER_METRICS, *SETTLEMENT_METRICS, *ORPHAN_METRICS)]
    return joined.fillna(0, subset=measures).select(
        "metric_date",
        *[field.name for field in ORDER_METRICS],
        _rate("matched_order_count", "discrepant_order_count").alias("order_reconciliation_rate"),
        *[field.name for field in SETTLEMENT_METRICS],
        _rate("matched_settlement_count", "discrepant_settlement_count").alias(
            "settlement_reconciliation_rate"
        ),
        *[field.name for field in ORPHAN_METRICS],
    )


def provider_metrics(settlements: DataFrame) -> DataFrame:
    """Aggregate payments and their settlements by provider."""
    return (
        settlements.groupBy("provider")
        .agg(*_settlement_measures())
        .withColumn(
            "settlement_reconciliation_rate",
            _rate("matched_settlement_count", "discrepant_settlement_count"),
        )
    )


def status_metrics(orders: DataFrame, settlements: DataFrame) -> DataFrame:
    """Aggregate both reconciliations by date, provider and status.

    The result is small and additive, so readers can filter and combine it
    without access to the individual records.
    """
    is_refund = F.col("event_type") == "refund"
    amount = F.abs("signed_amount_cents")
    order_rows = orders.select(
        F.lit("order").alias("reconciliation"),
        F.col("order_date").alias("metric_date"),
        F.lit(None).cast("string").alias("provider"),
        "status",
        "captured_amount_cents",
        "refunded_amount_cents",
        F.col("expected_amount_cents").alias("expected_cents"),
        F.col("captured_amount_cents").alias("actual_cents"),
        "absolute_exposure_cents",
    )
    settlement_rows = settlements.select(
        F.lit("settlement").alias("reconciliation"),
        F.col("payment_date").alias("metric_date"),
        "provider",
        "status",
        F.when(is_refund, 0).otherwise(amount).alias("captured_amount_cents"),
        F.when(is_refund, amount).otherwise(0).alias("refunded_amount_cents"),
        F.col("expected_settlement_cents").alias("expected_cents"),
        F.col("actual_settlement_cents").alias("actual_cents"),
        "absolute_exposure_cents",
    )
    keys = ["reconciliation", "metric_date", "provider", "status"]
    rows = order_rows.unionByName(settlement_rows)
    measures = [name for name in rows.columns if name not in keys]
    return rows.groupBy(*keys).agg(
        F.count(F.lit(1)).alias("record_count"),
        *[F.sum(name).alias(name) for name in measures],
    )


def _order_measures() -> list[Column]:
    matched = F.col("status") == OrderStatus.MATCHED.value
    pending = F.col("status") == OrderStatus.PENDING_PAYMENT.value
    exposure = F.col("absolute_exposure_cents")
    return [
        F.count(F.lit(1)).alias("order_count"),
        F.sum("expected_amount_cents").alias("expected_amount_cents"),
        F.sum("captured_amount_cents").alias("order_captured_amount_cents"),
        F.count_if(matched).alias("matched_order_count"),
        F.count_if(pending).alias("pending_order_count"),
        F.count_if(~matched & ~pending).alias("discrepant_order_count"),
        F.sum(F.when(pending, 0).otherwise(exposure)).alias("payment_exposure_cents"),
        F.sum(F.when(pending, exposure).otherwise(0)).alias("pending_payment_cents"),
    ]


def _settlement_measures() -> list[Column]:
    matched = F.col("status") == SettlementStatus.MATCHED.value
    pending = F.col("status") == SettlementStatus.PENDING_SETTLEMENT.value
    is_refund = F.col("event_type") == "refund"
    amount = F.abs("signed_amount_cents")
    exposure = F.col("absolute_exposure_cents")
    return [
        F.count(F.lit(1)).alias("payment_count"),
        F.sum(F.when(is_refund, 0).otherwise(amount)).alias("captured_amount_cents"),
        F.sum(F.when(is_refund, amount).otherwise(0)).alias("refunded_amount_cents"),
        F.sum("fee_cents").alias("fee_cents"),
        F.sum("expected_settlement_cents").alias("expected_settlement_cents"),
        F.sum("actual_settlement_cents").alias("actual_settlement_cents"),
        F.count_if(matched).alias("matched_settlement_count"),
        F.count_if(pending).alias("pending_settlement_count"),
        F.count_if(~matched & ~pending).alias("discrepant_settlement_count"),
        F.sum(F.when(pending, 0).otherwise(exposure)).alias("settlement_exposure_cents"),
        F.sum(F.when(pending, exposure).otherwise(0)).alias("pending_settlement_cents"),
    ]


def _rate(matched: str, discrepant: str) -> Column:
    """Return the matched share of items that are due, or null if none are due."""
    due = F.col(matched) + F.col(discrepant)
    return F.when(due > 0, F.col(matched) / due).cast(RATE_TYPE)
