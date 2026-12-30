"""Publication of run directories through a pointer file.

Each run writes to its own directory. A run becomes visible when the pointer
file is replaced, so a failed run never affects the published one. Each complete
run also describes itself, so that unpublished runs can be read by identifier.
"""

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from reconspark.utils.files import write_json_atomically

POINTER_FILE = "CURRENT.json"
RUNS_DIRECTORY = "runs"
DESCRIPTION_FILE = "SNAPSHOT.json"


class SnapshotError(RuntimeError):
    """Raised when a snapshot cannot be created or read."""


@dataclass(frozen=True)
class Snapshot:
    """Description of a complete run."""

    run_id: str
    created_at: datetime
    rule_version: str
    rules_fingerprint: str
    batch_ids: tuple[str, ...]
    # Row counts by dataset, then by outcome.
    counts: Mapping[str, Mapping[str, int]]
    as_of: datetime | None = None
    # Run of the layer below that the snapshot was built from.
    source_run_id: str | None = None


def create_run_directory(layer: Path, run_id: str) -> Path:
    """Create the directory of a new run."""
    directory = run_directory(layer, run_id)
    try:
        directory.mkdir(parents=True)
    except FileExistsError as error:
        raise SnapshotError(f"Run {run_id!r} already exists in {layer}") from error
    return directory


def run_directory(layer: Path, run_id: str) -> Path:
    """Return the directory of a run."""
    return layer / RUNS_DIRECTORY / run_id


def record_snapshot(layer: Path, snapshot: Snapshot) -> None:
    """Mark a run as complete without making it the current one."""
    directory = run_directory(layer, snapshot.run_id)
    if not directory.is_dir():
        raise SnapshotError(f"Run {snapshot.run_id!r} has no data in {layer}")
    write_json_atomically(directory / DESCRIPTION_FILE, _to_json(snapshot))


def publish_snapshot(layer: Path, snapshot: Snapshot) -> None:
    """Mark a run as complete and make it the current one."""
    record_snapshot(layer, snapshot)
    write_json_atomically(layer / POINTER_FILE, _to_json(snapshot))


def current_snapshot(layer: Path) -> Snapshot | None:
    """Return the published snapshot, or None if nothing has been published."""
    pointer = layer / POINTER_FILE
    return _read(pointer) if pointer.exists() else None


def load_snapshot(layer: Path, run_id: str) -> Snapshot:
    """Return the description of a complete run, published or not."""
    description = run_directory(layer, run_id) / DESCRIPTION_FILE
    if not description.exists():
        raise SnapshotError(f"Run {run_id!r} is missing or incomplete in {layer}")
    return _read(description)


def _to_json(snapshot: Snapshot) -> dict[str, Any]:
    return asdict(snapshot) | {
        "created_at": snapshot.created_at.isoformat(),
        "as_of": snapshot.as_of.isoformat() if snapshot.as_of else None,
    }


def _read(path: Path) -> Snapshot:
    try:
        content = json.loads(path.read_text(encoding="utf-8"))
        return Snapshot(
            run_id=content["run_id"],
            created_at=datetime.fromisoformat(content["created_at"]),
            rule_version=content["rule_version"],
            rules_fingerprint=content["rules_fingerprint"],
            batch_ids=tuple(content["batch_ids"]),
            counts=content["counts"],
            as_of=datetime.fromisoformat(content["as_of"]) if content["as_of"] else None,
            source_run_id=content["source_run_id"],
        )
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise SnapshotError(f"Cannot read {path}: {error!r}") from error
