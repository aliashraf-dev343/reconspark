"""Single-writer lock for a data directory."""

import json
import os
import socket
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

LOCK_FILE = ".reconspark.lock"


class LockError(RuntimeError):
    """Raised when another run holds the lock."""


@contextmanager
def writer_lock(data_directory: Path, run_id: str) -> Iterator[None]:
    """Hold the lock of a data directory.

    A crashed run leaves its lock behind. It is not removed automatically,
    because the run that created it could still be active.
    """
    data_directory.mkdir(parents=True, exist_ok=True)
    path = data_directory / LOCK_FILE
    try:
        # O_EXCL makes creation fail if the file exists, so only one process can succeed.
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError as error:
        raise LockError(
            f"Another run is using {data_directory} ({_describe(path)}). "
            f"If that process is no longer running, delete {path} and try again."
        ) from error
    owner = {
        "run_id": run_id,
        "process_id": os.getpid(),
        "host": socket.gethostname(),
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as file:
            json.dump(owner, file)
        yield
    finally:
        # If the lock was deleted by hand, another run may hold a new one.
        if _read_owner(path) == owner:
            path.unlink(missing_ok=True)


def _read_owner(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _describe(path: Path) -> str:
    owner = _read_owner(path)
    try:
        return (
            f"run {owner['run_id']}, process {owner['process_id']} on {owner['host']}, "
            f"started {owner['started_at']}"
        )
    except (KeyError, TypeError):
        return "owner unknown"
