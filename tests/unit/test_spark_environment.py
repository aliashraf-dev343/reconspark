import os

import pytest

from reconspark.utils import spark_session
from reconspark.utils.spark_session import SparkEnvironmentError, parse_java_major_version


@pytest.mark.parametrize(
    ("output", "expected"),
    [
        ('openjdk version "17.0.21" 2026-10-20', 17),
        ('openjdk version "21" 2023-09-19', 21),
        ('java version "1.8.0_401"', 8),
    ],
)
def test_java_version_is_parsed(output, expected):
    assert parse_java_major_version(output) == expected


def test_unreadable_java_version_is_reported():
    with pytest.raises(SparkEnvironmentError, match="Cannot read the Java version"):
        parse_java_major_version("not java")


def test_missing_java_is_reported(monkeypatch):
    monkeypatch.delenv("JAVA_HOME", raising=False)
    monkeypatch.setenv("PATH", "")
    with pytest.raises(SparkEnvironmentError, match="Java was not found"):
        spark_session._validate_java()


def test_invalid_java_home_is_reported(monkeypatch, tmp_path):
    monkeypatch.setenv("JAVA_HOME", str(tmp_path))
    with pytest.raises(SparkEnvironmentError, match="JAVA_HOME does not contain"):
        spark_session._validate_java()


def test_missing_hadoop_home_is_reported(monkeypatch):
    monkeypatch.delenv("HADOOP_HOME", raising=False)
    with pytest.raises(SparkEnvironmentError, match="HADOOP_HOME is not set"):
        spark_session._prepare_windows_hadoop()


def test_incomplete_hadoop_home_is_reported(monkeypatch, tmp_path):
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "winutils.exe").touch()
    monkeypatch.setenv("HADOOP_HOME", str(tmp_path))
    with pytest.raises(SparkEnvironmentError, match=r"does not contain: hadoop\.dll"):
        spark_session._prepare_windows_hadoop()


def test_hadoop_directory_is_added_to_path_once(monkeypatch, tmp_path):
    binaries = tmp_path / "bin"
    binaries.mkdir()
    for name in ("winutils.exe", "hadoop.dll"):
        (binaries / name).touch()
    monkeypatch.setenv("HADOOP_HOME", str(tmp_path))
    monkeypatch.setenv("PATH", "existing")
    spark_session._prepare_windows_hadoop()
    spark_session._prepare_windows_hadoop()
    assert os.environ["PATH"].split(os.pathsep) == [str(binaries), "existing"]
