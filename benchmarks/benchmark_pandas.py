"""Compares pandas and PySpark on the same order reconciliation, including reading Parquet."""

import time
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
from common import (
    ROOT,
    create_session,
    measure,
    parse_arguments,
    peak_process_memory_mb,
    save_results,
)
from prepare import SIZES
from pyspark.sql import SparkSession
from pyspark.sql import functions as F  # noqa: N812

from reconspark.reconciliation.orders import reconcile_orders
from reconspark.utils.configuration import ReconciliationRules, load_reconciliation_rules

AS_OF = datetime(2026, 1, 11, tzinfo=UTC)

Summary = dict[str, tuple[int, int]]


def reconcile_with_pandas(source: Path, rules: ReconciliationRules) -> Summary:
    """Return the number of orders and the exposure in cents for each status."""
    orders = pd.read_parquet(
        source / "orders", columns=["order_id", "order_ts", "expected_amount_cents"]
    )
    payments = pd.read_parquet(
        source / "payments", columns=["order_id", "event_type", "amount_cents"]
    )
    captures = payments[payments["event_type"] == "capture"]
    captured = captures.groupby("order_id")["amount_cents"].sum().rename("captured")
    result = orders.merge(captured, how="left", left_on="order_id", right_index=True)
    result["captured"] = result["captured"].fillna(0).astype("int64")
    variance = result["expected_amount_cents"] - result["captured"]
    deadline = result["order_ts"] + pd.Timedelta(hours=rules.payment_grace_period_hours)
    result["status"] = np.select(
        [variance == 0, variance < 0, deadline >= pd.Timestamp(AS_OF), result["captured"] == 0],
        ["MATCHED", "OVERPAYMENT", "PENDING_PAYMENT", "MISSING_PAYMENT"],
        "PARTIAL_PAYMENT",
    )
    result["exposure"] = variance.abs()
    summary = result.groupby("status")["exposure"].agg(["size", "sum"])
    return {status: (int(row["size"]), int(row["sum"])) for status, row in summary.iterrows()}


def reconcile_with_spark(spark: SparkSession, source: Path, rules: ReconciliationRules) -> Summary:
    """Return the same summary from the pipeline's own reconciliation."""
    orders = spark.read.parquet(str(source / "orders"))
    payments = spark.read.parquet(str(source / "payments"))
    rows = (
        reconcile_orders(orders, payments, AS_OF, rules)
        .groupBy("status")
        .agg(F.count(F.lit(1)), F.sum("absolute_exposure_cents"))
        .collect()
    )
    return {status: (count, exposure) for status, count, exposure in rows}


def main() -> None:
    arguments = parse_arguments(__doc__)
    rules = load_reconciliation_rules(ROOT / "configs" / "reconciliation_rules.yaml")
    results: dict = {str(size): {} for size in SIZES}
    summaries = {}
    # Sizes ascend, so the peak memory after each size belongs to that size.
    for size in SIZES:
        source = arguments.input / str(size)
        timing, summaries[size] = measure(
            lambda source=source: reconcile_with_pandas(source, rules)
        )
        results[str(size)]["pandas"] = timing | {"peak_memory_mb": peak_process_memory_mb()}

    spark, settings, startup = create_session("benchmark-pandas")
    try:
        for size in SIZES:
            source = arguments.input / str(size)
            started = time.perf_counter()
            reconcile_with_spark(spark, source, rules)
            first = time.perf_counter() - started
            timing, summary = measure(
                lambda source=source: reconcile_with_spark(spark, source, rules)
            )
            if summary != summaries[size]:
                raise RuntimeError(f"Different results for {size} orders")
            results[str(size)]["pyspark"] = timing | {"first_run_s": round(first, 3)}
            results[str(size)]["statuses"] = {name: count for name, (count, _) in summary.items()}
    finally:
        spark.stop()
    save_results("pandas_vs_pyspark", settings, {"spark_startup_s": round(startup, 2)} | results)


if __name__ == "__main__":
    main()
