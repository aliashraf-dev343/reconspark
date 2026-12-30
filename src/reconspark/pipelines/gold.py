"""Construction of the Gold layer from the Silver layer."""

from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from reconspark.pipelines.silver import read_silver
from reconspark.reconciliation.incremental import find_affected_keys, reconcile_affected
from reconspark.reconciliation.metrics import daily_metrics, provider_metrics, status_metrics
from reconspark.reconciliation.orders import find_orphan_payments, reconcile_orders
from reconspark.reconciliation.schemas import (
    DAILY_METRICS_SCHEMA,
    ORDER_RECONCILIATION_SCHEMA,
    ORPHAN_PAYMENTS_SCHEMA,
    ORPHAN_SETTLEMENTS_SCHEMA,
    PROVIDER_METRICS_SCHEMA,
    SETTLEMENT_RECONCILIATION_SCHEMA,
    STATUS_METRICS_SCHEMA,
)
from reconspark.reconciliation.settlements import find_orphan_settlements, reconcile_settlements
from reconspark.storage.snapshots import (
    Snapshot,
    SnapshotError,
    create_run_directory,
    current_snapshot,
    load_snapshot,
    publish_snapshot,
    record_snapshot,
    run_directory,
)
from reconspark.utils.configuration import ReconciliationRules
from reconspark.validation.data_quality import check_contract
from reconspark.validation.financial import check_conservation

# Schema and unique key of each dataset.
GOLD_CONTRACTS = {
    "order_reconciliation": (ORDER_RECONCILIATION_SCHEMA, "order_id"),
    "settlement_reconciliation": (SETTLEMENT_RECONCILIATION_SCHEMA, "payment_id"),
    "orphan_payments": (ORPHAN_PAYMENTS_SCHEMA, "payment_id"),
    "orphan_settlements": (ORPHAN_SETTLEMENTS_SCHEMA, "event_id"),
    "daily_metrics": (DAILY_METRICS_SCHEMA, "metric_date"),
    "provider_metrics": (PROVIDER_METRICS_SCHEMA, "provider"),
    "status_metrics": (
        STATUS_METRICS_SCHEMA,
        "reconciliation",
        "metric_date",
        "provider",
        "status",
    ),
}

_DETAIL_DATASETS = (
    "order_reconciliation",
    "settlement_reconciliation",
    "orphan_payments",
    "orphan_settlements",
)
_EVENT_TIMES = {"orders": "order_ts", "payments": "event_ts", "settlements": "settlement_ts"}


def build_gold(
    spark: SparkSession,
    silver: Path,
    gold: Path,
    rules: ReconciliationRules,
    run_id: str,
    as_of: datetime,
    incremental: bool = False,
    silver_run_id: str | None = None,
    publish: bool = True,
) -> Snapshot:
    """Reconcile validated data as of a point in time and publish the result.

    By default, the published Silver run is used and all results are calculated.
    An incremental build takes over the results of the published Gold run that
    cannot have changed. Events after the as-of time are left out and counted.
    Nothing is published if a contract or a financial check fails.
    """
    if as_of.tzinfo is None:
        raise SnapshotError("The as-of time must include a timezone")
    source = load_snapshot(silver, silver_run_id) if silver_run_id else current_snapshot(silver)
    if source is None:
        raise SnapshotError(f"Nothing has been published in {silver}")
    if source.rules_fingerprint != rules.fingerprint:
        raise SnapshotError(
            "Silver was built with different reconciliation rules. Rebuild the Silver layer first."
        )
    base = _incremental_base(gold, rules, as_of) if incremental else None
    known = _known_records(spark, silver, source.run_id, as_of)

    counts: dict[str, dict[str, int]] = {}
    if base is None:
        results = _write_results(
            spark, gold, run_id, rules, as_of, _reconcile_all(spark, known, as_of, rules)
        )
    else:
        previous = {name: read_gold(spark, gold, name, base.run_id) for name in _DETAIL_DATASETS}
        known_before = _known_records(spark, silver, base.source_run_id, base.as_of)
        affected = find_affected_keys(known_before, known, previous)
        affected.persist()
        try:
            counts["recalculated"] = {
                "orders": affected.order_ids.count(),
                "payment_families": affected.families.count(),
            }
            combined = reconcile_affected(spark, known, previous, affected, as_of, rules)
            results = _write_results(spark, gold, run_id, rules, as_of, combined)
        finally:
            affected.unpersist()
    check_conservation(known, results)

    counts |= {name: _count_by_status(results[name]) for name in _DETAIL_DATASETS}
    counts["after_as_of"] = {
        name: source.counts[name]["valid"] - known[name].count() for name in _EVENT_TIMES
    }
    snapshot = Snapshot(
        run_id=run_id,
        created_at=datetime.now(UTC),
        rule_version=rules.rule_version,
        rules_fingerprint=rules.fingerprint,
        batch_ids=source.batch_ids,
        counts=counts,
        as_of=as_of,
        source_run_id=source.run_id,
    )
    (publish_snapshot if publish else record_snapshot)(gold, snapshot)
    return snapshot


def read_gold(
    spark: SparkSession, gold: Path, dataset: str, run_id: str | None = None
) -> DataFrame:
    """Read a dataset from one run, by default the published one."""
    snapshot = load_snapshot(gold, run_id) if run_id else current_snapshot(gold)
    if snapshot is None:
        raise SnapshotError(f"Nothing has been published in {gold}")
    schema, *_ = GOLD_CONTRACTS[dataset]
    path = run_directory(gold, snapshot.run_id) / dataset
    return spark.read.schema(schema).parquet(str(path))


def _incremental_base(gold: Path, rules: ReconciliationRules, as_of: datetime) -> Snapshot:
    """Return the published run if its results can be taken over."""
    base = current_snapshot(gold)
    if base is None:
        problem = "there is no previous run"
    elif base.rules_fingerprint != rules.fingerprint:
        problem = "the reconciliation rules have changed"
    elif as_of < base.as_of:
        problem = f"the previous run is as of {base.as_of.isoformat()}, which is later"
    else:
        return base
    raise SnapshotError(f"An incremental run is not possible because {problem}. Use a full run.")


def _known_records(
    spark: SparkSession, silver: Path, run_id: str, as_of: datetime
) -> dict[str, DataFrame]:
    # Also checks that the run still exists, since old runs can be deleted manually.
    load_snapshot(silver, run_id)
    return {
        name: read_silver(spark, silver, name, run_id).where(F.col(event_time) <= F.lit(as_of))
        for name, event_time in _EVENT_TIMES.items()
    }


def _reconcile_all(
    spark: SparkSession,
    known: Mapping[str, DataFrame],
    as_of: datetime,
    rules: ReconciliationRules,
) -> dict[str, DataFrame]:
    orders, payments, settlements = known["orders"], known["payments"], known["settlements"]
    return {
        "order_reconciliation": reconcile_orders(orders, payments, as_of, rules),
        "settlement_reconciliation": reconcile_settlements(
            spark, payments, settlements, as_of, rules
        ),
        "orphan_payments": find_orphan_payments(orders, payments),
        "orphan_settlements": find_orphan_settlements(payments, settlements),
    }


def _write_results(
    spark: SparkSession,
    gold: Path,
    run_id: str,
    rules: ReconciliationRules,
    as_of: datetime,
    details: Mapping[str, DataFrame],
) -> dict[str, DataFrame]:
    """Write the results and the metrics derived from them, and check their contracts."""
    directory = create_run_directory(gold, run_id)

    def store(name: str, records: DataFrame) -> DataFrame:
        schema, *unique_key = GOLD_CONTRACTS[name]
        path = str(directory / name)
        records.withColumns(
            {
                "run_id": F.lit(run_id),
                "as_of_ts": F.lit(as_of),
                "rule_version": F.lit(rules.rule_version),
            }
        ).select(*schema.names).write.parquet(path)
        stored = spark.read.parquet(path)
        check_contract(stored, name, schema, *unique_key)
        return stored

    stored = {name: store(name, details[name]) for name in _DETAIL_DATASETS}
    # Metrics are derived from the stored results, which avoids repeating the joins.
    metrics = {
        "daily_metrics": daily_metrics(*stored.values()),
        "provider_metrics": provider_metrics(stored["settlement_reconciliation"]),
        "status_metrics": status_metrics(
            stored["order_reconciliation"], stored["settlement_reconciliation"]
        ),
    }
    return stored | {name: store(name, records) for name, records in metrics.items()}


def _count_by_status(records: DataFrame) -> dict[str, int]:
    rows = records.groupBy("status").count().orderBy("status").collect()
    return {row["status"]: row["count"] for row in rows}
