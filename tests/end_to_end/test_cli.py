"""Runs the documented commands in separate processes."""

import csv
import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).parents[2]


def run(*arguments: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "reconspark", *arguments],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=120,
    )


def test_generate_ingest_and_validate(tmp_path):
    data = str(tmp_path / "data")
    generated = run("generate", "--rows", "200", "--seed", "7", "--data-dir", data)
    assert generated.returncode == 0, generated.stderr

    ingested = run("ingest", "--data-dir", data, "--ingestion-ts", "2026-01-11T00:00:00Z")
    assert ingested.returncode == 0, ingested.stderr
    delivered = json.loads((tmp_path / "data/expected/dataset.json").read_text("utf-8"))
    manifests = [
        json.loads(path.read_text("utf-8"))
        for path in sorted((tmp_path / "data/bronze/_manifests").glob("*.json"))
    ]
    assert [manifest["batch_id"] for manifest in manifests] == ["batch_001", "batch_002"]
    for dataset, count in delivered["delivered_rows"].items():
        assert sum(item["datasets"][dataset]["row_count"] for item in manifests) == count

    validated = run("silver", "--data-dir", data)
    assert validated.returncode == 0, validated.stderr
    snapshot = json.loads((tmp_path / "data/silver/CURRENT.json").read_text("utf-8"))
    assert snapshot["batch_ids"] == ["batch_001", "batch_002"]
    for dataset, count in delivered["delivered_rows"].items():
        assert sum(snapshot["counts"][dataset].values()) == count

    backfill = ("backfill", "--data-dir", data, "--as-of", "2026-01-11T00:00:00Z")
    too_early = run(*backfill, "--input-cutoff", "2026-01-10T23:59:59Z")
    assert too_early.returncode == 1
    assert "were ingested by" in too_early.stderr
    rebuilt = run(*backfill, "--input-cutoff", "2026-01-11T00:00:00Z")
    assert rebuilt.returncode == 0, rebuilt.stderr
    assert len(list((tmp_path / "data/gold/runs").glob("*/SNAPSHOT.json"))) == 1
    assert not (tmp_path / "data/gold/CURRENT.json").exists()
    current = json.loads((tmp_path / "data/silver/CURRENT.json").read_text("utf-8"))
    assert current == snapshot


def test_full_run_reconciles_all_batches(tmp_path):
    data = tmp_path / "data"
    generated = run("generate", "--rows", "200", "--seed", "7", "--data-dir", str(data))
    assert generated.returncode == 0, generated.stderr
    full = run("run", "--mode", "full", "--as-of", "2026-01-11T00:00:00Z", "--data-dir", str(data))
    assert full.returncode == 0, full.stderr

    snapshot = json.loads((data / "gold/CURRENT.json").read_text("utf-8"))
    assert snapshot["as_of"] == "2026-01-11T00:00:00+00:00"
    for name in ("order_reconciliation", "settlement_reconciliation"):
        path = data / "expected" / "as_of_2026-01-11" / f"{name}.csv"
        with path.open(encoding="utf-8", newline="") as file:
            expected = Counter(row["status"] for row in csv.DictReader(file))
        assert snapshot["counts"][name] == expected


def test_failures_return_a_nonzero_exit_code(tmp_path):
    missing = run("ingest", "--data-dir", str(tmp_path))
    assert missing.returncode == 1
    assert "No batches found" in missing.stderr
    # The mistake is reported before Spark starts.
    assert "WARN" not in missing.stderr
    assert run("generate", "--rows", "many").returncode == 2
