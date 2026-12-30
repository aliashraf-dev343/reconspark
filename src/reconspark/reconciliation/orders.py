"""Order-to-payment reconciliation."""

from datetime import datetime
from enum import StrEnum

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F  # noqa: N812

from reconspark.utils.configuration import ReconciliationRules


class OrderStatus(StrEnum):
    """Outcome of comparing an order with its payments."""

    MATCHED = "MATCHED"
    PENDING_PAYMENT = "PENDING_PAYMENT"
    MISSING_PAYMENT = "MISSING_PAYMENT"
    PARTIAL_PAYMENT = "PARTIAL_PAYMENT"
    OVERPAYMENT = "OVERPAYMENT"


ORPHAN_PAYMENT = "ORPHAN_PAYMENT"


def order_status(variance: Column, captured: Column, deadline: Column, as_of: Column) -> Column:
    """Classify an order. The deadline itself still counts as on time."""
    return (
        F.when(variance == 0, OrderStatus.MATCHED.value)
        .when(variance < 0, OrderStatus.OVERPAYMENT.value)
        .when(as_of <= deadline, OrderStatus.PENDING_PAYMENT.value)
        .when(captured == 0, OrderStatus.MISSING_PAYMENT.value)
        .otherwise(OrderStatus.PARTIAL_PAYMENT.value)
    )


def reconcile_orders(
    orders: DataFrame, payments: DataFrame, as_of: datetime, rules: ReconciliationRules
) -> DataFrame:
    """Compare each order with its captured payments. The result has one row per order."""
    is_capture = F.col("event_type") == "capture"
    amount = F.col("amount_cents")
    # Payments are reduced to one row per order before the join, so amounts cannot be multiplied.
    totals = payments.groupBy("order_id").agg(
        F.sum(F.when(is_capture, amount).otherwise(0)).alias("captured"),
        F.sum(F.when(is_capture, 0).otherwise(amount)).alias("refunded"),
        F.collect_list(F.when(is_capture, F.struct("provider", "amount_cents"))).alias("charges"),
        F.sort_array(F.collect_list("payment_id")).alias("payment_ids"),
    )
    captured = F.coalesce("captured", F.lit(0))
    variance = F.col("expected_amount_cents") - captured
    deadline = F.expr(f"timestampadd(HOUR, {rules.payment_grace_period_hours}, order_ts)")
    has_repeated_charge = F.size(F.array_distinct("charges")) < F.size("charges")
    return orders.join(totals, "order_id", "left").select(
        "order_id",
        "customer_id",
        "order_ts",
        F.to_date("order_ts").alias("order_date"),
        "currency",
        "expected_amount_cents",
        captured.alias("captured_amount_cents"),
        F.coalesce("refunded", F.lit(0)).alias("refunded_amount_cents"),
        variance.alias("payment_variance_cents"),
        F.abs(variance).alias("absolute_exposure_cents"),
        deadline.alias("payment_deadline_ts"),
        order_status(variance, captured, deadline, F.lit(as_of)).alias("status"),
        F.coalesce((variance < 0) & has_repeated_charge, F.lit(False)).alias(
            "suspected_duplicate_charge"
        ),
        F.coalesce("payment_ids", F.array().cast("array<string>")).alias("payment_ids"),
        F.col("batch_id").alias("source_batch_id"),
        "source_file",
    )


def find_orphan_payments(orders: DataFrame, payments: DataFrame) -> DataFrame:
    """Return payments whose order has not been received."""
    return payments.join(orders.select("order_id"), "order_id", "left_anti").select(
        "payment_id",
        "order_id",
        "provider",
        "event_type",
        "event_ts",
        F.to_date("event_ts").alias("payment_date"),
        "amount_cents",
        F.lit(ORPHAN_PAYMENT).alias("status"),
        F.col("batch_id").alias("source_batch_id"),
        "source_file",
    )
