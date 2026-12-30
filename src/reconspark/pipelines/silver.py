"""Construction of the Silver layer from ingested batches."""

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from reconspark.ingestion.bronze import read_bronze
from reconspark.ingestion.manifests import IngestionError, list_batches, read_manifest
from reconspark.storage.snapshots import (
    Snapshot,
    SnapshotError,
    create_run_directory,
    current_snapshot,
    publish_snapshot,
    record_snapshot,
    run_directory,
)
from reconspark.transformations.schemas import SOURCE_SCHEMAS, with_ingestion_metadata
from reconspark.transformations.silver import (
    REJECTED_RECORD_SCHEMA,
    Outcome,
    classify_records,
    duplicate_records,
    quarantined_records,
    valid_records,
)
from reconspark.utils.configuration import ReconciliationRules
from reconspark.validation.data_quality import check_all_records_accounted_for, check_contract

DUPLICATES_DIRECTORY = "duplicates"
QUARANTINE_DIRECTORY = "quarantine"

SILVER_SCHEMAS = {
    dataset: with_ingestion_metadata(schema) for dataset, schema in SOURCE_SCHEMAS.items()
}
DUPLICATES_SCHEMA = REJECTED_RECORD_SCHEMA
QUARANTINE_SCHEMA = StructType(
    [
        *REJECTED_RECORD_SCHEMA.fields,
        StructField("reason_codes", ArrayType(StringType()), nullable=False),
    ]
)

# Settlement identifiers may be shared by several allocations, so events identify settlements.
UNIQUE_KEYS = {"orders": "order_id", "payments": "payment_id", "settlements": "event_id"}


def build_silver(
    spark: SparkSession,
    bronze: Path,
    silver: Path,
    rules: ReconciliationRules,
    run_id: str,
    batch_ids: Sequence[str] | None = None,
    publish: bool = True,
) -> Snapshot:
    """Validate and deduplicate ingested batches, then publish the result.

    The layer is rebuilt from all selected batches, because a new record can
    change the outcome of an earlier one. Nothing is published if a check fails.
    Without `publish`, the run is completed but does not become the current one.
    """
    selected = tuple(list_batches(bronze) if batch_ids is None else batch_ids)
    if not selected:
        raise IngestionError(f"No ingested batches found in {bronze}")
    directory = create_run_directory(silver, run_id)
    counts = {
        dataset: _build_dataset(spark, bronze, directory, dataset, rules, selected)
        for dataset in SOURCE_SCHEMAS
    }
    snapshot = Snapshot(
        run_id=run_id,
        created_at=datetime.now(UTC),
        rule_version=rules.rule_version,
        rules_fingerprint=rules.fingerprint,
        batch_ids=selected,
        counts=counts,
    )
    (publish_snapshot if publish else record_snapshot)(silver, snapshot)
    return snapshot


def batches_ingested_by(bronze: Path, cutoff: datetime) -> list[str]:
    """Return the batches whose ingestion time is not later than the cutoff."""
    return [
        batch_id
        for batch_id in list_batches(bronze)
        if read_manifest(bronze, batch_id).ingestion_ts <= cutoff
    ]


def read_silver(
    spark: SparkSession, silver: Path, dataset: str, run_id: str | None = None
) -> DataFrame:
    """Read a validated dataset from one run, by default the published one."""
    directory = run_directory(silver, run_id) if run_id else _published_directory(silver)
    return _read(spark, directory / dataset, SILVER_SCHEMAS[dataset])


def read_quarantine(spark: SparkSession, silver: Path) -> DataFrame:
    """Read the quarantined records of all datasets from the published run."""
    directory = _published_directory(silver) / QUARANTINE_DIRECTORY
    return _read(spark, directory / "*", QUARANTINE_SCHEMA)


def read_duplicates(spark: SparkSession, silver: Path) -> DataFrame:
    """Read the removed duplicates of all datasets from the published run."""
    directory = _published_directory(silver) / DUPLICATES_DIRECTORY
    return _read(spark, directory / "*", DUPLICATES_SCHEMA)


def _build_dataset(
    spark: SparkSession,
    bronze: Path,
    directory: Path,
    dataset: str,
    rules: ReconciliationRules,
    batch_ids: Sequence[str],
) -> dict[str, int]:
    targets = {
        Outcome.VALID: directory / dataset,
        Outcome.DUPLICATE: directory / DUPLICATES_DIRECTORY / dataset,
        Outcome.QUARANTINED: directory / QUARANTINE_DIRECTORY / dataset,
    }
    classified = classify_records(read_bronze(spark, bronze, dataset, batch_ids), dataset, rules)
    # Three outputs are written from this result, which would otherwise be computed three times.
    classified.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        valid_records(classified, dataset).write.parquet(str(targets[Outcome.VALID]))
        duplicate_records(classified, dataset).write.parquet(str(targets[Outcome.DUPLICATE]))
        quarantined_records(classified, dataset).write.parquet(str(targets[Outcome.QUARANTINED]))
    finally:
        classified.unpersist()

    schema = SILVER_SCHEMAS[dataset]
    outcomes = {
        Outcome.VALID.value: check_contract(
            # Without a schema, so that the stored column types are checked.
            spark.read.parquet(str(targets[Outcome.VALID])),
            dataset,
            schema,
            UNIQUE_KEYS[dataset],
        ),
        Outcome.DUPLICATE.value: _read(
            spark, targets[Outcome.DUPLICATE], DUPLICATES_SCHEMA
        ).count(),
        Outcome.QUARANTINED.value: _read(
            spark, targets[Outcome.QUARANTINED], QUARANTINE_SCHEMA
        ).count(),
    }
    # The manifests were written during ingestion, so this does not rely on the counts above.
    received = sum(
        read_manifest(bronze, batch_id).datasets[dataset].row_count for batch_id in batch_ids
    )
    check_all_records_accounted_for(dataset, received, outcomes)
    return outcomes


def _published_directory(silver: Path) -> Path:
    snapshot = current_snapshot(silver)
    if snapshot is None:
        raise SnapshotError(f"Nothing has been published in {silver}")
    return run_directory(silver, snapshot.run_id)


def _read(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    return spark.read.schema(schema).parquet(str(path))
