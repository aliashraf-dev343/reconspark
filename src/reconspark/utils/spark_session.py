"""Creation of the Spark session. All Spark configuration is applied here."""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from reconspark.utils.configuration import SparkSettings

REQUIRED_JAVA_VERSION = 17

# These settings affect results, so they are not exposed as configuration.
_CORRECTNESS_SETTINGS = {
    "spark.sql.session.timeZone": "UTC",
    # Without ANSI mode, integer overflow wraps around and invalid casts return NULL silently.
    "spark.sql.ansi.enabled": "true",
    # The default, INT96, is deprecated in Parquet and does not support filter pushdown.
    "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
}


class SparkEnvironmentError(RuntimeError):
    """Raised when the local machine cannot run Spark."""


def create_spark_session(settings: SparkSettings) -> SparkSession:
    """Validate the local environment and return a configured Spark session."""
    _validate_java()
    if sys.platform == "win32":
        _prepare_windows_hadoop()
    # Local mode needs no network access. Loopback also avoids address lookups
    # that can fail when a VPN is active.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Python workers must use the active virtual environment. When a session is created from
    # Python, PySpark reads this variable and ignores the spark.pyspark.python setting.
    os.environ["PYSPARK_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.appName(settings.app_name)
        .master(settings.master)
        .config("spark.driver.memory", settings.driver_memory)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", settings.shuffle_partitions)
        .config("spark.ui.enabled", str(settings.ui_enabled).lower())
    )
    for key, value in _CORRECTNESS_SETTINGS.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def parse_java_major_version(version_output: str) -> int:
    """Extract the major version from the output of `java -version`."""
    match = re.search(r'version "(\d+)(?:\.(\d+))?', version_output)
    if not match:
        raise SparkEnvironmentError(f"Cannot read the Java version from: {version_output!r}")
    major, minor = match.groups()
    # Java 8 and earlier report themselves as 1.8, 1.7 and so on.
    return int(minor) if major == "1" and minor else int(major)


def _validate_java() -> None:
    java_home = os.environ.get("JAVA_HOME")
    java = shutil.which("java", path=str(Path(java_home, "bin"))) if java_home else None
    if java_home and java is None:
        raise SparkEnvironmentError(f"JAVA_HOME does not contain bin/java: {java_home}")
    java = java or shutil.which("java")
    if java is None:
        raise SparkEnvironmentError(
            f"Java was not found. Install Java {REQUIRED_JAVA_VERSION} and set JAVA_HOME."
        )
    result = subprocess.run([java, "-version"], capture_output=True, text=True, timeout=30)
    version = parse_java_major_version(result.stderr + result.stdout)
    if version != REQUIRED_JAVA_VERSION:
        raise SparkEnvironmentError(
            f"Java {REQUIRED_JAVA_VERSION} is required, but {java} is version {version}."
        )


def _prepare_windows_hadoop() -> None:
    hadoop_home = os.environ.get("HADOOP_HOME")
    if not hadoop_home:
        raise SparkEnvironmentError(
            "HADOOP_HOME is not set. On Windows, Spark needs winutils.exe and hadoop.dll "
            "to write local files. See the installation section of README.md."
        )
    bin_directory = Path(hadoop_home, "bin")
    missing = [
        name for name in ("winutils.exe", "hadoop.dll") if not (bin_directory / name).is_file()
    ]
    if missing:
        raise SparkEnvironmentError(f"{bin_directory} does not contain: {', '.join(missing)}")
    # The JVM finds hadoop.dll through PATH, which it inherits when it starts.
    if str(bin_directory) not in os.environ["PATH"].split(os.pathsep):
        os.environ["PATH"] = f"{bin_directory}{os.pathsep}{os.environ['PATH']}"
