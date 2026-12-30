"""Compares join strategies, Adaptive Query Execution settings and skewed keys."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime

from common import (
    ROOT,
    StageMetrics,
    create_session,
    join_operators,
    measure,
    parse_arguments,
    save_results,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from reconspark.reconciliation.orders import reconcile_orders
from reconspark.utils.configuration import load_reconciliation_rules

SIZE = "1000000"
SKEW_ROWS = 4_000_000
SKEW_KEYS = 100_000


@contextmanager
def configured(spark: SparkSession, **settings: str) -> Iterator[None]:
    """Apply Spark SQL settings temporarily. Double underscores stand for dots."""
    names = {name.replace("__", "."): value for name, value in settings.items()}
    previous = {name: spark.conf.get(name, None) for name in names}
    for name, value in names.items():
        spark.conf.set(name, value)
    try:
        yield
    finally:
        for name, value in previous.items():
            spark.conf.unset(name) if value is None else spark.conf.set(name, value)


def summarize(metrics: StageMetrics, build) -> tuple[dict, tuple]:
    """Measure a query that `build` creates, and record its plan and stage metrics."""
    executed: list[DataFrame] = []

    def run() -> tuple:
        frame = build()
        executed[:] = [frame]
        # first() would plan a separate query, and the plan of this frame would stay unexecuted.
        return tuple(frame.collect()[0])

    timing, answer = measure(run)
    observed = metrics.of(run)
    return timing | {"joins": join_operators(executed[0])} | observed, answer


def require_same(name: str, answers: dict[str, tuple]) -> None:
    if len(set(answers.values())) != 1:
        raise RuntimeError(f"Different results for {name}: {answers}")


def compare_provider_join(spark, metrics, payments, rules) -> dict:
    """Join payments with the three-row provider configuration."""
    entries = list(rules.settlement_sla_hours.items())
    values = ", ".join(f"('{provider}', {hours})" for provider, hours in entries)
    providers = spark.sql(f"SELECT * FROM VALUES {values} AS rules(provider, sla_hours)")
    total = (F.count(F.lit(1)), F.sum(F.col("amount_cents") + F.col("sla_hours")))
    results, answers = {}, {}
    for strategy in ("broadcast", "merge"):
        results[strategy], answers[strategy] = summarize(
            metrics,
            lambda strategy=strategy: payments.join(
                providers.hint(strategy), "provider", "left"
            ).agg(*total),
        )
    require_same("provider join", answers)
    return results


def compare_adaptive_execution(spark, metrics, orders, payments, rules) -> dict:
    """Reconcile orders with and without AQE, for two numbers of shuffle partitions."""
    as_of = datetime(2026, 1, 11, tzinfo=UTC)
    results, answers = {}, {}
    for partitions in ("8", "200"):
        for adaptive in ("true", "false"):
            name = f"aqe_{adaptive}_partitions_{partitions}"
            with configured(
                spark,
                spark__sql__adaptive__enabled=adaptive,
                spark__sql__shuffle__partitions=partitions,
            ):
                results[name], answers[name] = summarize(
                    metrics,
                    lambda: reconcile_orders(orders, payments, as_of, rules).agg(
                        F.count("status"), F.sum("absolute_exposure_cents")
                    ),
                )
    require_same("adaptive execution", answers)
    return results


def compare_skew(spark, metrics) -> dict:
    """Join generated rows in which one key can hold 80% of all rows."""
    keys = spark.range(SKEW_KEYS).select(
        F.col("id").alias("key"), (F.col("id") % 7).alias("weight")
    )
    uniform = F.col("id") % SKEW_KEYS
    distributions = {
        "uniform": uniform,
        "skewed": F.when(F.col("id") % 10 < 8, F.lit(0)).otherwise(uniform),
    }
    results = {}
    for distribution, key in distributions.items():
        # The hash makes rows wide enough for the shuffled partitions to differ clearly in size.
        rows = spark.range(SKEW_ROWS).select(
            key.alias("key"), F.sha2(F.col("id").cast("string"), 256).alias("text")
        )
        answers = {}
        for handling in ("true", "false"):
            name = f"{distribution}_skew_handling_{handling}"
            with configured(
                spark,
                spark__sql__autoBroadcastJoinThreshold="-1",
                spark__sql__adaptive__skewJoin__enabled=handling,
                # The defaults target partitions of hundreds of megabytes.
                spark__sql__adaptive__skewJoin__skewedPartitionThresholdInBytes="16MB",
                spark__sql__adaptive__advisoryPartitionSizeInBytes="16MB",
            ):
                results[name], answers[name] = summarize(
                    metrics,
                    lambda rows=rows: rows.join(keys, "key").agg(
                        F.count(F.lit(1)), F.sum(F.length("text") + F.col("weight"))
                    ),
                )
        require_same(distribution, answers)
    return results


def main() -> None:
    arguments = parse_arguments(__doc__)
    rules = load_reconciliation_rules(ROOT / "configs" / "reconciliation_rules.yaml")
    spark, settings, _ = create_session("benchmark-joins")
    metrics = StageMetrics(spark)
    try:
        orders = spark.read.parquet(str(arguments.input / SIZE / "orders"))
        payments = spark.read.parquet(str(arguments.input / SIZE / "payments"))
        results = {
            "payment_rows": payments.count(),
            "provider_join": compare_provider_join(spark, metrics, payments, rules),
            "adaptive_execution": compare_adaptive_execution(
                spark, metrics, orders, payments, rules
            ),
            "skew_rows": SKEW_ROWS,
            "skew": compare_skew(spark, metrics),
        }
    finally:
        spark.stop()
    save_results("joins", settings, results)


if __name__ == "__main__":
    main()
