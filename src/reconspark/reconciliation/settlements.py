"""Payment-to-settlement reconciliation."""

from datetime import datetime
from enum import StrEnum

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from reconspark.utils.configuration import ReconciliationRules


class SettlementStatus(StrEnum):
    """Outcome of comparing a payment with its settlement."""

    MATCHED = "MATCHED"
    PENDING_SETTLEMENT = "PENDING_SETTLEMENT"
    MISSING_SETTLEMENT = "MISSING_SETTLEMENT"
    SETTLEMENT_MISMATCH = "SETTLEMENT_MISMATCH"


ORPHAN_SETTLEMENT = "ORPHAN_SETTLEMENT"


def settlement_status(
    expected: Column, variance: Column, has_allocation: Column, deadline: Column, as_of: Column
) -> Column:
    """Classify a payment. The deadline itself still counts as on time.

    A settlement is incomplete when the variance has the sign of the expected
    amount. This also holds for refunds, whose amounts are negative.
    """
    is_incomplete = ((variance > 0) & (expected > 0)) | ((variance < 0) & (expected < 0))
    return (
        F.when(variance == 0, SettlementStatus.MATCHED.value)
        .when(~is_incomplete, SettlementStatus.SETTLEMENT_MISMATCH.value)
        .when(as_of <= deadline, SettlementStatus.PENDING_SETTLEMENT.value)
        .when(has_allocation, SettlementStatus.SETTLEMENT_MISMATCH.value)
        .otherwise(SettlementStatus.MISSING_SETTLEMENT.value)
    )


def reconcile_settlements(
    spark: SparkSession,
    payments: DataFrame,
    settlements: DataFrame,
    as_of: datetime,
    rules: ReconciliationRules,
) -> DataFrame:
    """Compare each payment with its settlement. The result has one row per payment."""
    # Allocations are reduced to one row per payment before the join, so that split
    # settlements cannot multiply payments.
    settled = settlements.groupBy("payment_id").agg(
        F.sum("settled_amount_cents").alias("settled"),
        F.sort_array(F.collect_set("settlement_id")).alias("settlement_ids"),
    )
    is_refund = F.col("event_type") == "refund"
    signed = F.when(is_refund, -F.col("amount_cents")).otherwise(F.col("amount_cents"))
    expected = signed - F.col("fee_cents")
    actual = F.coalesce("settled", F.lit(0))
    variance = expected - actual
    deadline = F.expr("timestampadd(HOUR, settlement_sla_hours, event_ts)")
    status = settlement_status(
        expected, variance, F.col("settled").isNotNull(), deadline, F.lit(as_of)
    )
    exceeds = is_refund & (F.col("total_refunded") > F.col("capture_amount"))
    return (
        payments.join(settled, "payment_id", "left")
        .join(_refund_totals(payments), "original_payment_id", "left")
        .join(F.broadcast(_provider_rules(spark, rules)), "provider", "left")
        .select(
            "payment_id",
            "order_id",
            "provider",
            "event_type",
            "original_payment_id",
            "event_ts",
            F.to_date("event_ts").alias("payment_date"),
            "currency",
            signed.alias("signed_amount_cents"),
            "fee_cents",
            expected.alias("expected_settlement_cents"),
            actual.alias("actual_settlement_cents"),
            variance.alias("settlement_variance_cents"),
            F.abs(variance).alias("absolute_exposure_cents"),
            deadline.alias("settlement_deadline_ts"),
            status.alias("status"),
            F.coalesce(exceeds, F.lit(False)).alias("refund_exceeds_capture"),
            (is_refund & F.col("capture_amount").isNull()).alias("refund_capture_unresolved"),
            F.coalesce("settlement_ids", F.array().cast("array<string>")).alias("settlement_ids"),
            F.col("batch_id").alias("source_batch_id"),
            "source_file",
        )
    )


def find_orphan_settlements(payments: DataFrame, settlements: DataFrame) -> DataFrame:
    """Return settlement allocations whose payment has not been received."""
    return settlements.join(payments.select("payment_id"), "payment_id", "left_anti").select(
        "event_id",
        "settlement_id",
        "payment_id",
        "settlement_ts",
        F.to_date("settlement_ts").alias("settlement_date"),
        "settled_amount_cents",
        F.lit(ORPHAN_SETTLEMENT).alias("status"),
        F.col("batch_id").alias("source_batch_id"),
        "source_file",
    )


def _refund_totals(payments: DataFrame) -> DataFrame:
    """Return the refunded total and the capture amount for each refunded payment."""
    refunded = (
        payments.where(F.col("event_type") == "refund")
        .groupBy("original_payment_id")
        .agg(F.sum("amount_cents").alias("total_refunded"))
    )
    captures = payments.where(F.col("event_type") == "capture").select(
        F.col("payment_id").alias("original_payment_id"),
        F.col("amount_cents").alias("capture_amount"),
    )
    return refunded.join(captures, "original_payment_id", "left")


def _provider_rules(spark: SparkSession, rules: ReconciliationRules) -> DataFrame:
    entries = F.array(
        *[
            F.struct(F.lit(provider).alias("provider"), F.lit(hours).alias("settlement_sla_hours"))
            for provider, hours in rules.settlement_sla_hours.items()
        ]
    )
    return spark.range(1).select(F.inline(entries))
