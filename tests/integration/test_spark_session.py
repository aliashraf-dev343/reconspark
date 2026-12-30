import sys
from datetime import UTC, datetime

import pytest
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import functions as F  # noqa: N812

from reconspark.transformations.schemas import PAYMENTS_SCHEMA


def test_session_applies_settings(spark):
    assert spark.version == "3.5.10"
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "2"
    assert spark.sparkContext.getConf().get("spark.driver.memory") == "1g"


def test_python_workers_use_the_active_environment(spark):
    def interpreter_prefix(_):
        import sys as worker_sys

        return worker_sys.prefix

    assert spark.sparkContext.range(1).map(interpreter_prefix).collect() == [sys.prefix]


def test_integer_overflow_fails_instead_of_wrapping(spark):
    amounts = spark.range(2).select(F.lit(2**63 - 1).alias("amount_cents"))
    with pytest.raises((PySparkException, Py4JJavaError), match="overflow"):
        amounts.agg(F.sum("amount_cents")).collect()


def test_parquet_round_trip_preserves_schema_and_values(spark, tmp_path):
    event_ts = datetime(2026, 1, 5, 10, 1, 0, 123456, tzinfo=UTC)
    rows = [
        ("E1", "P1", "O1", "Stripe", "capture", 2**53 + 1, 1480, event_ts, None, "USD"),
        ("E2", "R1", "O1", "Stripe", "refund", 1999, 0, event_ts, "P1", "USD"),
    ]
    path = str(tmp_path / "payments")
    spark.createDataFrame(rows, PAYMENTS_SCHEMA).write.parquet(path)
    restored = spark.read.parquet(path)

    # Spark marks every column of a file source as nullable, so nullability is not compared.
    assert [(f.name, f.dataType) for f in restored.schema] == [
        (f.name, f.dataType) for f in PAYMENTS_SCHEMA
    ]
    result = restored.orderBy("event_id").withColumn("event_ts", F.unix_micros("event_ts"))
    expected_micros = int(event_ts.timestamp()) * 1_000_000 + event_ts.microsecond
    assert [tuple(row) for row in result.collect()] == [
        (*row[:7], expected_micros, *row[8:]) for row in rows
    ]
