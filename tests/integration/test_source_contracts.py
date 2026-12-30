"""Checks that Spark reads the source files according to the data contracts."""

import csv
from pathlib import Path

import pytest
from pyspark.sql import functions as F  # noqa: N812

from reconspark.transformations.schemas import EVENT_KEYS, SOURCE_SCHEMAS, raw_schema

FIXTURES = Path(__file__).parents[1] / "fixtures"


def read_raw(spark, dataset):
    return spark.read.csv(
        str(FIXTURES / "input" / "batch_001" / f"{dataset}.csv"),
        schema=raw_schema(SOURCE_SCHEMAS[dataset]),
        header=True,
        # Compare the header with the schema instead of ignoring it.
        enforceSchema=False,
    )


@pytest.mark.parametrize(
    ("dataset", "row_count"), [("orders", 19), ("payments", 34), ("settlements", 21)]
)
def test_raw_schema_keeps_every_row(spark, dataset, row_count):
    assert len(read_raw(spark, dataset).collect()) == row_count


def test_raw_schema_keeps_values_that_cannot_be_converted(spark):
    payments = {row["event_id"]: row for row in read_raw(spark, "payments").collect()}
    assert payments["EVT-P803"]["amount_cents"] == "12.50"
    assert payments["EVT-P805"]["event_ts"] == "not-a-timestamp"
    assert payments["EVT-P801"]["order_id"] is None


@pytest.mark.parametrize("dataset", SOURCE_SCHEMAS)
def test_valid_rows_convert_to_the_typed_schema(spark, dataset):
    with (FIXTURES / "expected" / "quarantine.csv").open(encoding="utf-8", newline="") as file:
        quarantined = [
            row["event_key"] for row in csv.DictReader(file) if row["dataset"] == dataset
        ]
    schema = SOURCE_SCHEMAS[dataset]
    # ANSI mode makes a failed cast raise, so a successful collect proves every value converts.
    typed = (
        read_raw(spark, dataset)
        .where(~F.col(EVENT_KEYS[dataset]).isin(quarantined))
        .select([F.col(field.name).cast(field.dataType) for field in schema.fields])
    )
    rows = typed.collect()
    assert rows
    assert [(f.name, f.dataType) for f in typed.schema] == [(f.name, f.dataType) for f in schema]
    required = [field.name for field in schema.fields if not field.nullable]
    assert not [row for row in rows if any(row[name] is None for name in required)]
