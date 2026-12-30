"""Checks that a dataset satisfies its contract before publication."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import StructType


class DataQualityError(RuntimeError):
    """Raised when a dataset must not be published."""


def check_contract(records: DataFrame, name: str, schema: StructType, *unique_key: str) -> int:
    """Check column types, required values and key uniqueness, and return the row count."""
    expected = [(field.name, field.dataType) for field in schema.fields]
    actual = [(field.name, field.dataType) for field in records.schema.fields]
    if actual != expected:
        raise DataQualityError(f"{name}: the columns do not match the contract")

    required = [field.name for field in schema.fields if not field.nullable]
    row = records.agg(
        F.count(F.lit(1)).alias("row_count"),
        # A struct is counted even if one of its key columns is null.
        F.count_distinct(F.struct(*unique_key)).alias("key_count"),
        *[F.count_if(F.col(column).isNull()).alias(f"missing_{column}") for column in required],
    ).first()
    missing = [column for column in required if row[f"missing_{column}"]]
    if missing:
        raise DataQualityError(f"{name}: required values are missing in {', '.join(missing)}")
    if row["key_count"] != row["row_count"]:
        key = ", ".join(unique_key)
        raise DataQualityError(
            f"{name}: {row['row_count']} rows share {row['key_count']} values of {key}"
        )
    return row["row_count"]


def check_all_records_accounted_for(name: str, received: int, outcomes: dict[str, int]) -> None:
    """Check that every received record has exactly one outcome."""
    total = sum(outcomes.values())
    if total != received:
        details = ", ".join(f"{outcome}={count}" for outcome, count in outcomes.items())
        raise DataQualityError(f"{name}: received {received} records but found {total} ({details})")
