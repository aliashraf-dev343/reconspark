"""Terminates a running pipeline process and checks that the next run recovers."""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parents[2]


def start(*arguments: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "reconspark", *arguments],
        cwd=ROOT,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
    )


def finish(*arguments: str) -> tuple[int, str]:
    process = start(*arguments)
    _, errors = process.communicate(timeout=180)
    return process.returncode, errors


def test_terminated_run_keeps_published_results_and_can_be_repeated(tmp_path):
    data = tmp_path / "data"
    location = ("--data-dir", str(data))
    assert finish("generate", "--rows", "100", *location)[0] == 0
    code, errors = finish("run", "--as-of", "2026-01-10T00:00:00Z", *location)
    assert code == 0, errors
    pointer = data / "gold" / "CURRENT.json"
    published = pointer.read_text(encoding="utf-8")
    silver_run = (data / "silver" / "CURRENT.json").read_text(encoding="utf-8")

    # Terminate the process after Silver was published, while Gold is being built.
    interrupted = start("run", "--as-of", "2026-01-11T00:00:00Z", *location)
    for line in interrupted.stderr:
        if "event=snapshot_published" in line and "stage=silver" in line:
            break
    interrupted.kill()
    interrupted.communicate(timeout=60)
    assert (data / "silver" / "CURRENT.json").read_text(encoding="utf-8") != silver_run
    assert pointer.read_text(encoding="utf-8") == published

    lock = data / ".reconspark.lock"
    code, errors = finish("run", "--as-of", "2026-01-11T00:00:00Z", *location)
    assert code == 1
    assert "Another run is using" in errors
    lock.unlink()

    code, errors = finish(
        "run", "--mode", "incremental", "--as-of", "2026-01-11T00:00:00Z", *location
    )
    assert code == 0, errors
    assert not lock.exists()
    snapshot = json.loads(pointer.read_text(encoding="utf-8"))
    assert snapshot["as_of"] == "2026-01-11T00:00:00+00:00"
    assert snapshot["counts"]["recalculated"]["orders"] < 100
