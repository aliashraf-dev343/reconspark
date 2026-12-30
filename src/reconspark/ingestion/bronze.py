"""Immutable ingestion of source CSV batches into the Bronze layer.

A batch is written to a staging directory, checked, moved into place and only
then recorded in a manifest. Readers use manifests to find batches, so an
interrupted ingestion is never visible.
"""

import hashlib
import shutil
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import StringType, StructField, StructType

from reconspark.ingestion.manifests import (
    BatchConflictError,
    BatchManifest,
    DatasetManifest,
    FileFingerprint,
    IngestionError,
    fingerprint,
    list_batches,
    read_manifest,
    validate_batch_id,
    verify_stored_files,
    write_manifest,
)
from reconspark.transformations.schemas import (
    MALFORMED_RECORD_COLUMN,
    SOURCE_SCHEMAS,
    bronze_schema,
    raw_schema,
)

STAGING_DIRECTORY = "_staging"
UNCOMMITTED_DIRECTORY = "_uncommitted"

# Longest path that Spark adds below a staging directory: dataset, separator and file name.
_STAGED_PATH_LENGTH = 90


@dataclass(frozen=True)
class IngestionResult:
    """Outcome of an ingestion request."""

    manifest: BatchManifest
    already_ingested: bool
    # Leftovers of an interrupted ingestion that were moved aside.
    recovered: tuple[Path, ...] = ()


@dataclass(frozen=True)
class _SourceFile:
    path: Path
    fingerprint: FileFingerprint
    row_count: int
    modified_ns: int


def ingest_batch(
    spark: SparkSession, source: Path, bronze: Path, batch_id: str, ingestion_ts: datetime
) -> IngestionResult:
    """Ingest one batch of source files.

    Repeating an ingested batch with the same contents changes nothing. Reusing
    its identifier with different contents raises BatchConflictError.
    """
    validate_batch_id(batch_id)
    if ingestion_ts.tzinfo is None:
        raise IngestionError("The ingestion time must include a timezone")
    sources = {
        dataset: _inspect_source(source / f"{dataset}.csv", schema.names)
        for dataset, schema in SOURCE_SCHEMAS.items()
    }
    existing = read_manifest(bronze, batch_id)
    if existing is not None:
        _reject_conflict(existing, sources)
        verify_stored_files(bronze, existing)
        return IngestionResult(existing, already_ingested=True)

    recovered = _set_aside_uncommitted(bronze, batch_id)
    staging = bronze / STAGING_DIRECTORY / f"{batch_id}-{_short_id()}"
    try:
        _require_path_length(staging)
        datasets = {
            dataset: _stage_dataset(spark, file, dataset, staging, batch_id, ingestion_ts)
            for dataset, file in sources.items()
        }
        for dataset in datasets:
            target = bronze / dataset / batch_id
            target.parent.mkdir(parents=True, exist_ok=True)
            (staging / dataset).rename(target)
        manifest = BatchManifest(batch_id, ingestion_ts, datasets)
        write_manifest(bronze, manifest)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return IngestionResult(manifest, already_ingested=False, recovered=recovered)


def read_bronze(
    spark: SparkSession, bronze: Path, dataset: str, batch_ids: Sequence[str] | None = None
) -> DataFrame:
    """Read completed batches after checking that their files are unmodified."""
    paths = []
    for batch_id in list_batches(bronze) if batch_ids is None else batch_ids:
        manifest = read_manifest(bronze, batch_id)
        if manifest is None:
            raise IngestionError(f"Batch {batch_id!r} has not been ingested")
        verify_stored_files(bronze, manifest, [dataset])
        paths.append(str(bronze / dataset / batch_id))
    schema = bronze_schema(SOURCE_SCHEMAS[dataset])
    if not paths:
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).parquet(*paths)


def _inspect_source(path: Path, columns: list[str]) -> _SourceFile:
    """Check a source file's encoding and header, and hash and count its lines."""
    digest = hashlib.sha256()
    row_count = 0
    try:
        before = path.stat()
        with path.open("rb") as file:
            header = file.readline()
            digest.update(header)
            if header.decode("utf-8").rstrip("\r\n").split(",") != columns:
                raise IngestionError(f"{path}: the header must be {','.join(columns)}")
            for line in file:
                digest.update(line)
                # Spark skips blank lines, so they are not records.
                if line.decode("utf-8").strip():
                    row_count += 1
    except OSError as error:
        raise IngestionError(f"Cannot read source file {path}: {error}") from error
    except UnicodeDecodeError as error:
        raise IngestionError(f"{path} is not valid UTF-8: {error}") from error
    return _SourceFile(
        path, FileFingerprint(before.st_size, digest.hexdigest()), row_count, before.st_mtime_ns
    )


def _reject_conflict(manifest: BatchManifest, sources: dict[str, _SourceFile]) -> None:
    changed = [
        dataset
        for dataset, file in sources.items()
        if manifest.datasets[dataset].source != file.fingerprint
    ]
    if changed:
        raise BatchConflictError(
            f"Batch {manifest.batch_id!r} was already ingested with different contents "
            f"for: {', '.join(changed)}"
        )


def _set_aside_uncommitted(bronze: Path, batch_id: str) -> tuple[Path, ...]:
    """Move data without a manifest out of the way.

    It is kept rather than deleted, because a missing manifest can also mean
    that the manifest of a completed batch was lost.
    """
    moved = []
    holding = bronze / UNCOMMITTED_DIRECTORY / f"{batch_id}-{_short_id()}"
    for dataset in SOURCE_SCHEMAS:
        leftover = bronze / dataset / batch_id
        if leftover.exists():
            holding.mkdir(parents=True, exist_ok=True)
            leftover.rename(holding / dataset)
            moved.append(holding / dataset)
    return tuple(moved)


def _short_id() -> str:
    # Short, because Windows limits paths to 260 characters by default.
    return uuid.uuid4().hex[:8]


def _require_path_length(staging: Path) -> None:
    """Fail early if the files that Spark writes would be too deep to open."""
    probe = staging / ("x" * _STAGED_PATH_LENGTH)
    try:
        staging.mkdir(parents=True)
        probe.touch()
        probe.unlink()
    except OSError as error:
        raise IngestionError(
            f"Cannot create files below {staging}. Check its permissions, and on Windows use a "
            f"data directory with a shorter path or enable long paths: {error}"
        ) from error


def _stage_dataset(
    spark: SparkSession,
    source: _SourceFile,
    dataset: str,
    staging: Path,
    batch_id: str,
    ingestion_ts: datetime,
) -> DatasetManifest:
    schema = SOURCE_SCHEMAS[dataset]
    read_schema = StructType(
        [*raw_schema(schema).fields, StructField(MALFORMED_RECORD_COLUMN, StringType())]
    )
    target = staging / dataset
    (
        spark.read.csv(
            str(source.path),
            schema=read_schema,
            header=True,
            mode="PERMISSIVE",
            columnNameOfCorruptRecord=MALFORMED_RECORD_COLUMN,
        )
        .withColumns(
            {
                "ingestion_ts": F.lit(ingestion_ts),
                "batch_id": F.lit(batch_id),
                "source_file": F.lit(source.path.name),
            }
        )
        .write.parquet(str(target))
    )
    row_count, malformed_count = (
        spark.read.schema(bronze_schema(schema))
        .parquet(str(target))
        .agg(F.count(F.lit(1)), F.count(MALFORMED_RECORD_COLUMN))
        .first()
    )
    if row_count != source.row_count:
        raise IngestionError(
            f"{source.path}: read {row_count} of {source.row_count} records; nothing was ingested"
        )
    after = source.path.stat()
    if (after.st_size, after.st_mtime_ns) != (source.fingerprint.size_bytes, source.modified_ns):
        raise IngestionError(f"{source.path} changed during ingestion; nothing was ingested")
    return DatasetManifest(
        source_file=source.path.name,
        source=source.fingerprint,
        row_count=row_count,
        malformed_count=malformed_count,
        stored_files={
            f"{dataset}/{batch_id}/{path.name}": fingerprint(path)
            for path in sorted(target.glob("*.parquet"))
        },
    )
