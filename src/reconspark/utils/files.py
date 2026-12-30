"""File system helpers."""

import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

_REPLACE_ATTEMPTS = 20
_REPLACE_DELAY_S = 0.1


def write_json_atomically(path: Path, content: Any) -> None:
    """Replace a JSON file in one step, so that readers never see a partial file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="\n") as file:
            json.dump(content, file, indent=2)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        _replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _replace(source: Path, target: Path) -> None:
    for attempt in range(1, _REPLACE_ATTEMPTS + 1):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            # Windows refuses to replace a file while another process has it open for reading.
            if attempt == _REPLACE_ATTEMPTS:
                raise
            time.sleep(_REPLACE_DELAY_S)
