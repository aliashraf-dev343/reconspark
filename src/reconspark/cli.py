"""Command-line interface."""

import argparse
import time
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from reconspark.generators.dataset import (
    LANDING_DIRECTORY,
    GenerationError,
    GenerationRequest,
    generate_dataset,
)
from reconspark.ingestion.bronze import ingest_batch
from reconspark.ingestion.manifests import IngestionError
from reconspark.pipelines.gold import build_gold
from reconspark.pipelines.silver import batches_ingested_by, build_silver
from reconspark.storage.locking import LockError, writer_lock
from reconspark.storage.snapshots import Snapshot, SnapshotError
from reconspark.utils.configuration import (
    ConfigurationError,
    load_generator_settings,
    load_reconciliation_rules,
    load_spark_settings,
)
from reconspark.utils.logging import configure_logging, get_logger
from reconspark.utils.spark_session import SparkEnvironmentError, create_spark_session
from reconspark.validation.data_quality import DataQualityError

BRONZE_DIRECTORY = "bronze"
SILVER_DIRECTORY = "silver"
GOLD_DIRECTORY = "gold"

_EXPECTED_ERRORS = (
    ConfigurationError,
    DataQualityError,
    GenerationError,
    IngestionError,
    LockError,
    SnapshotError,
    SparkEnvironmentError,
)


def main(arguments: Sequence[str] | None = None) -> int:
    """Run one command. Return 0 on success and 1 on failure."""
    options = _build_parser().parse_args(arguments)
    configure_logging()
    run_id = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"
    logger = get_logger(run_id, options.command)
    started = time.perf_counter()
    logger.info("started")
    try:
        options.handler(options, logger)
    except _EXPECTED_ERRORS as error:
        logger.error("failed", fields={"error": error, "duration_s": _elapsed(started)})
        return 1
    except Exception:
        logger.exception("failed", fields={"duration_s": _elapsed(started)})
        return 1
    logger.info("finished", fields={"status": "success", "duration_s": _elapsed(started)})
    return 0


def _generate(options: argparse.Namespace, logger) -> None:
    request = GenerationRequest(
        rows=options.rows,
        seed=options.seed,
        start=options.start,
        days=options.days,
        batches=options.batches,
    )
    counts = generate_dataset(
        request,
        load_generator_settings(options.config_dir / "generator.yaml"),
        load_reconciliation_rules(options.config_dir / "reconciliation_rules.yaml"),
        options.data_dir,
    )
    logger.info("dataset_written", fields={"path": options.data_dir, **counts})


def _ingest(options: argparse.Namespace, logger) -> None:
    batch_ids = _delivered_batches(options)
    with _writing_session(options, logger) as spark:
        _run_bronze(spark, options, batch_ids, logger)


def _silver(options: argparse.Namespace, logger) -> None:
    with _writing_session(options, logger) as spark:
        _run_silver(spark, options, logger)


def _gold(options: argparse.Namespace, logger) -> None:
    with _writing_session(options, logger) as spark:
        _run_gold(spark, options, logger)


def _run(options: argparse.Namespace, logger) -> None:
    run_id = logger.extra["run_id"]
    batch_ids = _delivered_batches(options)
    with _writing_session(options, logger) as spark:
        _run_bronze(spark, options, batch_ids, get_logger(run_id, "bronze"))
        _run_silver(spark, options, get_logger(run_id, "silver"))
        _run_gold(
            spark, options, get_logger(run_id, "gold"), incremental=options.mode == "incremental"
        )


def _backfill(options: argparse.Namespace, logger) -> None:
    bronze = options.data_dir / BRONZE_DIRECTORY
    batch_ids = batches_ingested_by(bronze, options.input_cutoff)
    if not batch_ids:
        raise IngestionError(
            f"No batches in {bronze} were ingested by {options.input_cutoff.isoformat()}"
        )
    run_id = logger.extra["run_id"]
    with _writing_session(options, logger) as spark:
        _run_silver(spark, options, get_logger(run_id, "silver"), batch_ids, publish=False)
        _run_gold(spark, options, get_logger(run_id, "gold"), silver_run_id=run_id, publish=False)


@contextmanager
def _writing_session(options: argparse.Namespace, logger) -> Iterator[SparkSession]:
    """Start Spark while holding the lock, so that a second run fails before it starts Spark."""
    settings = load_spark_settings(options.config_dir / "spark.yaml")
    with writer_lock(options.data_dir, logger.extra["run_id"]):
        spark = create_spark_session(settings)
        try:
            yield spark
        finally:
            spark.stop()


def _delivered_batches(options: argparse.Namespace) -> list[str]:
    """List the batches to ingest. Called before Spark starts, so that mistakes fail quickly."""
    if options.batch_id:
        return [options.batch_id]
    landing = options.data_dir / LANDING_DIRECTORY
    batch_ids = sorted(path.name for path in landing.glob("*") if path.is_dir())
    if not batch_ids:
        raise IngestionError(f"No batches found in {landing}")
    return batch_ids


def _run_bronze(
    spark: SparkSession, options: argparse.Namespace, batch_ids: Sequence[str], logger
) -> None:
    landing = options.data_dir / LANDING_DIRECTORY
    for batch_id in batch_ids:
        started = time.perf_counter()
        result = ingest_batch(
            spark,
            landing / batch_id,
            options.data_dir / BRONZE_DIRECTORY,
            batch_id,
            options.ingestion_ts or datetime.now(UTC),
        )
        for path in result.recovered:
            logger.warning("uncommitted_data_moved", fields={"batch_id": batch_id, "path": path})
        for dataset, details in result.manifest.datasets.items():
            logger.info(
                "batch_already_ingested" if result.already_ingested else "batch_ingested",
                fields={
                    "batch_id": batch_id,
                    "dataset": dataset,
                    "records": details.row_count,
                    "malformed": details.malformed_count,
                },
            )
        logger.info(
            "batch_finished", fields={"batch_id": batch_id, "duration_s": _elapsed(started)}
        )


def _run_silver(
    spark: SparkSession,
    options: argparse.Namespace,
    logger,
    batch_ids: Sequence[str] | None = None,
    publish: bool = True,
) -> None:
    started = time.perf_counter()
    snapshot = build_silver(
        spark,
        options.data_dir / BRONZE_DIRECTORY,
        options.data_dir / SILVER_DIRECTORY,
        load_reconciliation_rules(options.config_dir / "reconciliation_rules.yaml"),
        logger.extra["run_id"],
        batch_ids,
        publish,
    )
    _log_snapshot(snapshot, started, publish, logger)


def _run_gold(
    spark: SparkSession,
    options: argparse.Namespace,
    logger,
    incremental: bool = False,
    silver_run_id: str | None = None,
    publish: bool = True,
) -> None:
    started = time.perf_counter()
    snapshot = build_gold(
        spark,
        options.data_dir / SILVER_DIRECTORY,
        options.data_dir / GOLD_DIRECTORY,
        load_reconciliation_rules(options.config_dir / "reconciliation_rules.yaml"),
        logger.extra["run_id"],
        options.as_of,
        incremental,
        silver_run_id,
        publish,
    )
    _log_snapshot(snapshot, started, publish, logger)


def _log_snapshot(snapshot: Snapshot, started: float, publish: bool, logger) -> None:
    for name, counts in snapshot.counts.items():
        logger.info("counts", fields={"dataset": name, **counts})
    logger.info(
        "snapshot_published" if publish else "snapshot_recorded",
        fields={"batches": len(snapshot.batch_ids), "duration_s": _elapsed(started)},
    )


def _build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--data-dir", type=Path, default=Path("data"), help="data directory (default: data)"
    )
    common.add_argument(
        "--config-dir",
        type=Path,
        default=Path("configs"),
        help="configuration directory (default: configs)",
    )

    parser = argparse.ArgumentParser(prog="reconspark", description="Financial reconciliation")
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser(
        "generate", parents=[common], help="generate synthetic source data"
    )
    generate.add_argument("--rows", type=int, required=True, help="number of orders")
    generate.add_argument("--seed", type=int, default=42, help="random seed (default: 42)")
    generate.add_argument(
        "--start",
        type=_utc_timestamp,
        default=datetime(2026, 1, 1, tzinfo=UTC),
        help="start of the order period (default: 2026-01-01T00:00:00Z)",
    )
    generate.add_argument(
        "--days", type=int, default=10, help="length of the period in days (default: 10)"
    )
    generate.add_argument(
        "--batches",
        type=int,
        default=2,
        help="number of batches; each after the first covers one day (default: 2)",
    )
    generate.set_defaults(handler=_generate)

    ingest = commands.add_parser(
        "ingest", parents=[common], help="ingest source batches into the Bronze layer"
    )
    ingest.add_argument("--batch-id", help="batch to ingest (default: all delivered batches)")
    ingest.add_argument(
        "--ingestion-ts",
        type=_utc_timestamp,
        help="ingestion time to record (default: the current time)",
    )
    ingest.set_defaults(handler=_ingest)

    silver = commands.add_parser(
        "silver", parents=[common], help="validate all ingested batches and publish the result"
    )
    silver.set_defaults(handler=_silver)

    as_of = argparse.ArgumentParser(add_help=False)
    as_of.add_argument(
        "--as-of",
        type=_utc_timestamp,
        required=True,
        help="time at which deadlines are evaluated; later events are left out",
    )
    gold = commands.add_parser(
        "gold", parents=[common, as_of], help="reconcile the published Silver data"
    )
    gold.set_defaults(handler=_gold)

    run = commands.add_parser(
        "run", parents=[common, as_of], help="ingest, validate and reconcile all batches"
    )
    run.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="full",
        help="recalculate all results, or only those that can have changed (default: full)",
    )
    run.set_defaults(handler=_run, batch_id=None, ingestion_ts=None)

    backfill = commands.add_parser(
        "backfill",
        parents=[common, as_of],
        help="rebuild past results without replacing the published ones",
    )
    backfill.add_argument(
        "--input-cutoff",
        type=_utc_timestamp,
        required=True,
        help="use only batches ingested by this time",
    )
    backfill.set_defaults(handler=_backfill)
    return parser


def _utc_timestamp(text: str) -> datetime:
    try:
        value = datetime.fromisoformat(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"not an ISO 8601 timestamp: {text!r}") from error
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError(f"timestamp needs a timezone, such as 'Z': {text!r}")
    return value.astimezone(UTC)


def _elapsed(started: float) -> float:
    return round(time.perf_counter() - started, 2)
