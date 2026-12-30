"""Measurement helpers shared by the benchmarks."""

import argparse
import ctypes
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from reconspark.utils.configuration import SparkSettings, load_spark_settings
from reconspark.utils.spark_session import create_spark_session

ROOT = Path(__file__).parents[1]
RESULTS = Path(__file__).parent / "results"
REPEATS = 3

_STAGE_METRICS = (
    "inputBytes",
    "shuffleReadBytes",
    "shuffleWriteBytes",
    "memoryBytesSpilled",
    "diskBytesSpilled",
)


def parse_arguments(description: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--input",
        type=Path,
        default=ROOT / "data" / "benchmark",
        help="directory written by prepare.py (default: data/benchmark)",
    )
    return parser.parse_args()


def create_session(name: str) -> tuple[SparkSession, SparkSettings, float]:
    """Start Spark with the repository configuration and return the startup time."""
    settings = load_spark_settings(ROOT / "configs" / "spark.yaml")
    settings = SparkSettings(**(vars(settings) | {"app_name": name, "ui_enabled": True}))
    started = time.perf_counter()
    spark = create_spark_session(settings)
    # The first job initializes the executor, which belongs to the startup cost.
    spark.range(1).count()
    return spark, settings, time.perf_counter() - started


def measure(action: Callable[[], Any], repeats: int = REPEATS) -> tuple[dict[str, Any], Any]:
    """Time an action after one unrecorded run, and return the last result as well.

    The first run is excluded because it includes compilation and cold file caches.
    """
    action()
    durations = []
    result = None
    for _ in range(repeats):
        started = time.perf_counter()
        result = action()
        durations.append(time.perf_counter() - started)
    return {
        "median_s": round(statistics.median(durations), 3),
        "runs_s": [round(duration, 3) for duration in durations],
    }, result


def run_all_rows(records: DataFrame) -> None:
    """Compute every column of every row without storing the result."""
    records.write.format("noop").mode("overwrite").save()


class StageMetrics:
    """Reads the metrics of completed stages from the Spark UI."""

    def __init__(self, spark: SparkSession) -> None:
        context = spark.sparkContext
        self._url = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}"

    def of(self, action: Callable[[], Any]) -> dict[str, Any]:
        """Run an action once and return the totals of its stages."""
        before = {stage["stageId"] for stage in self._completed_stages()}
        action()
        time.sleep(1)  # The UI receives metrics asynchronously.
        stages = [stage for stage in self._completed_stages() if stage["stageId"] not in before]
        totals = {name: sum(stage[name] for stage in stages) for name in _STAGE_METRICS}
        result = {"tasks": sum(stage["numTasks"] for stage in stages), **totals}
        # Uneven partitions show in the stage that reads the most shuffled data.
        joined = max(stages, key=lambda stage: stage["shuffleReadBytes"])
        if joined["shuffleReadBytes"]:
            tasks = self._get(
                f"/stages/{joined['stageId']}/{joined['attemptId']}/taskSummary?quantiles=0.5,1.0"
            )
            result["largest_shuffle_read_stage"] = {
                "tasks": joined["numTasks"],
                "task_time_ms_median_max": tasks["executorRunTime"],
                "task_read_bytes_median_max": tasks["shuffleReadMetrics"]["readBytes"],
            }
        return result

    def _completed_stages(self) -> list[dict[str, Any]]:
        return self._get("/stages?status=complete")

    def _get(self, path: str) -> Any:
        with urllib.request.urlopen(self._url + path, timeout=10) as response:
            return json.load(response)


def join_operators(records: DataFrame) -> list[str]:
    """Return the join operators of a plan. With AQE, the frame must have been executed."""
    plan = records._jdf.queryExecution().executedPlan().toString().split("Initial Plan")[0]
    return re.findall(
        r"\b(BroadcastHashJoin|SortMergeJoin(?:\(skew=true\))?|ShuffledHashJoin)", plan
    )


def peak_process_memory_mb() -> float:
    """Return the highest physical memory use of this Python process so far."""
    if sys.platform != "win32":
        import resource

        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)

    class Counters(ctypes.Structure):
        _fields_ = [("cb", ctypes.c_ulong), ("PageFaultCount", ctypes.c_ulong)] + [
            (name, ctypes.c_size_t)
            for name in (
                "PeakWorkingSetSize",
                "WorkingSetSize",
                "QuotaPeakPagedPoolUsage",
                "QuotaPagedPoolUsage",
                "QuotaPeakNonPagedPoolUsage",
                "QuotaNonPagedPoolUsage",
                "PagefileUsage",
                "PeakPagefileUsage",
            )
        ]

    counters = Counters(cb=ctypes.sizeof(Counters))
    kernel = ctypes.windll.kernel32
    kernel.GetCurrentProcess.restype = ctypes.c_void_p
    kernel.K32GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ulong]
    kernel.K32GetProcessMemoryInfo(kernel.GetCurrentProcess(), ctypes.byref(counters), counters.cb)
    return round(counters.PeakWorkingSetSize / 1e6, 1)


def directory_size(path: Path) -> int:
    """Return the size of the data files below a directory."""
    return sum(file.stat().st_size for file in path.rglob("part-*") if file.is_file())


def save_results(name: str, settings: SparkSettings, results: dict[str, Any]) -> None:
    """Write the results with the conditions under which they were measured."""
    RESULTS.mkdir(parents=True, exist_ok=True)
    content = {
        "benchmark": name,
        "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "synthetic_data": True,
        "repeats": REPEATS,
        "environment": _environment(settings),
        "results": results,
    }
    path = RESULTS / f"{name}.json"
    path.write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(results, indent=2))


def _environment(settings: SparkSettings) -> dict[str, Any]:
    java_home = os.environ.get("JAVA_HOME")
    command = str(Path(java_home, "bin", "java")) if java_home else "java"
    java = subprocess.run([command, "-version"], capture_output=True, text=True).stderr
    packages = {}
    for package in ("pyspark", "pandas", "pyarrow"):
        try:
            packages[package] = version(package)
        except PackageNotFoundError:
            packages[package] = None
    return {
        "operating_system": platform.platform(),
        "processor": platform.processor(),
        "logical_processors": os.cpu_count(),
        "python": platform.python_version(),
        "java": java.splitlines()[0] if java else None,
        **packages,
        "spark_master": settings.master,
        "driver_memory": settings.driver_memory,
        "shuffle_partitions": settings.shuffle_partitions,
    }
