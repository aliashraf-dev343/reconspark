"""Checks that reconciliation neither loses nor multiplies money."""

from collections.abc import Mapping

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F  # noqa: N812

from reconspark.validation.data_quality import DataQualityError


def check_conservation(silver: Mapping[str, DataFrame], gold: Mapping[str, DataFrame]) -> None:
    """Compare counts and amounts between the Silver input and the Gold results."""
    is_capture = F.col("event_type") == "capture"
    amount = F.col("amount_cents")
    captured = F.when(is_capture, amount).otherwise(0)
    refunded = F.when(is_capture, 0).otherwise(amount)
    signed = F.when(is_capture, amount).otherwise(-amount)

    orders = _totals(silver["orders"], expected=F.col("expected_amount_cents"))
    payments = _totals(
        silver["payments"],
        captured=captured,
        refunded=refunded,
        signed=signed,
        fees=F.col("fee_cents"),
    )
    settlements = _totals(silver["settlements"], settled=F.col("settled_amount_cents"))
    order_results = _totals(
        gold["order_reconciliation"],
        expected=F.col("expected_amount_cents"),
        captured=F.col("captured_amount_cents"),
        refunded=F.col("refunded_amount_cents"),
        exposure=F.col("absolute_exposure_cents"),
    )
    settlement_results = _totals(
        gold["settlement_reconciliation"],
        signed=F.col("signed_amount_cents"),
        fees=F.col("fee_cents"),
        settled=F.col("actual_settlement_cents"),
        exposure=F.col("absolute_exposure_cents"),
    )
    orphan_payments = _totals(gold["orphan_payments"], captured=captured, refunded=refunded)
    orphan_settlements = _totals(gold["orphan_settlements"], settled=F.col("settled_amount_cents"))
    daily = _totals(
        gold["daily_metrics"],
        orders=F.col("order_count"),
        payments=F.col("payment_count"),
        expected=F.col("expected_amount_cents"),
        settled=F.col("actual_settlement_cents"),
        orphan_settled=F.col("orphan_settlement_cents"),
        payment_exposure=F.col("payment_exposure_cents") + F.col("pending_payment_cents"),
        settlement_exposure=F.col("settlement_exposure_cents") + F.col("pending_settlement_cents"),
    )
    providers = _totals(
        gold["provider_metrics"],
        payments=F.col("payment_count"),
        settled=F.col("actual_settlement_cents"),
    )

    checks = {
        "order count": (orders["rows"], order_results["rows"]),
        "expected order amount": (orders["expected"], order_results["expected"]),
        "payment count": (payments["rows"], settlement_results["rows"]),
        "signed payment amount": (payments["signed"], settlement_results["signed"]),
        "fees": (payments["fees"], settlement_results["fees"]),
        "captured amount": (
            payments["captured"],
            order_results["captured"] + orphan_payments["captured"],
        ),
        "refunded amount": (
            payments["refunded"],
            order_results["refunded"] + orphan_payments["refunded"],
        ),
        "settled amount": (
            settlements["settled"],
            settlement_results["settled"] + orphan_settlements["settled"],
        ),
        "daily order count": (orders["rows"], daily["orders"]),
        "daily payment count": (payments["rows"], daily["payments"]),
        "daily expected amount": (orders["expected"], daily["expected"]),
        "daily settled amount": (
            settlements["settled"],
            daily["settled"] + daily["orphan_settled"],
        ),
        "daily payment exposure": (order_results["exposure"], daily["payment_exposure"]),
        "daily settlement exposure": (
            settlement_results["exposure"],
            daily["settlement_exposure"],
        ),
        "provider payment count": (payments["rows"], providers["payments"]),
        "provider settled amount": (settlement_results["settled"], providers["settled"]),
    }
    failures = [
        f"{name}: input {source}, result {result}"
        for name, (source, result) in checks.items()
        if source != result
    ]
    if failures:
        raise DataQualityError(f"Reconciliation does not balance. {'; '.join(failures)}")


def _totals(records: DataFrame, **amounts: Column) -> dict[str, int]:
    row = records.agg(
        F.count(F.lit(1)).alias("rows"),
        *[F.coalesce(F.sum(amount), F.lit(0)).alias(name) for name, amount in amounts.items()],
    ).first()
    return row.asDict()
