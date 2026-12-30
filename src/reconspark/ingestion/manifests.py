"""Batch manifests, which record what was ingested and mark a batch as complete."""

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

from reconspark.utils.files import write_json_atomically

MANIFEST_DIRECTORY = "_manifests"

_BATCH_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}")


class IngestionError(RuntimeError):
    """Raised when a batch cannot be ingested or read safely."""


class BatchConflictError(IngestionError):
    """Raised when a batch identifier is reused with different contents."""


class BronzeIntegrityError(IngestionError):
    """Raised when stored Bronze data no longer matches its manifest."""


@dataclass(frozen=True)
class FileFingerprint:
    """Size and hash of one file."""

    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class DatasetManifest:
    """Source and stored files of one dataset within a batch."""

    source_file: str
    source: FileFingerprint
    row_count: int
    malformed_count: int
    # Keyed by path relative to the Bronze directory.
    stored_files: Mapping[str, FileFingerprint]


@dataclass(frozen=True)
class BatchManifest:
    """Record of one completely ingested batch."""

    batch_id: str
    ingestion_ts: datetime
    datasets: Mapping[str, DatasetManifest]


def validate_batch_id(batch_id: str) -> None:
    """Reject identifiers that are unsafe as directory names."""
    if not _BATCH_ID_PATTERN.fullmatch(batch_id):
        raise IngestionError(
            f"Invalid batch identifier {batch_id!r}: use letters, digits, '-' and '_'"
        )


def fingerprint(path: Path) -> FileFingerprint:
    """Hash a file without loading it into memory."""
    with path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    return FileFingerprint(path.stat().st_size, digest)


def manifest_path(bronze: Path, batch_id: str) -> Path:
    """Return the location of a batch's manifest."""
    validate_batch_id(batch_id)
    return bronze / MANIFEST_DIRECTORY / f"{batch_id}.json"


def write_manifest(bronze: Path, manifest: BatchManifest) -> None:
    """Record a batch as complete."""
    content = asdict(manifest) | {"ingestion_ts": manifest.ingestion_ts.isoformat()}
    write_json_atomically(manifest_path(bronze, manifest.batch_id), content)


def read_manifest(bronze: Path, batch_id: str) -> BatchManifest | None:
    """Return the manifest of a batch, or None if the batch was never completed."""
    path = manifest_path(bronze, batch_id)
    if not path.exists():
        return None
    try:
        content = json.loads(path.read_text(encoding="utf-8"))
        datasets = {
            name: DatasetManifest(
                source_file=entry["source_file"],
                source=FileFingerprint(**entry["source"]),
                row_count=entry["row_count"],
                malformed_count=entry["malformed_count"],
                stored_files={
                    file: FileFingerprint(**values)
                    for file, values in entry["stored_files"].items()
                },
            )
            for name, entry in content["datasets"].items()
        }
        ingestion_ts = datetime.fromisoformat(content["ingestion_ts"])
        return BatchManifest(content["batch_id"], ingestion_ts, datasets)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        raise BronzeIntegrityError(f"Cannot read manifest {path}: {error!r}") from error


def list_batches(bronze: Path) -> list[str]:
    """Return the identifiers of all completed batches in ascending order."""
    return sorted(path.stem for path in (bronze / MANIFEST_DIRECTORY).glob("[!.]*.json"))


def verify_stored_files(
    bronze: Path, manifest: BatchManifest, datasets: Iterable[str] | None = None
) -> None:
    """Check that the stored files are exactly those recorded in the manifest."""
    for name in datasets if datasets is not None else manifest.datasets:
        recorded = manifest.datasets[name].stored_files
        directory = bronze / name / manifest.batch_id
        present = {path.relative_to(bronze).as_posix() for path in directory.glob("*.parquet")}
        if present != set(recorded):
            raise BronzeIntegrityError(
                f"Batch {manifest.batch_id!r}: files of {name!r} differ from the manifest"
            )
        for file, expected in recorded.items():
            if fingerprint(bronze / file) != expected:
                raise BronzeIntegrityError(
                    f"Batch {manifest.batch_id!r}: {file} was modified after ingestion"
                )
