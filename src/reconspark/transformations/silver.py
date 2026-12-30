"""Classification of Bronze records as valid, duplicate or quarantined."""

from enum import StrEnum
from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from reconspark.transformations.schemas import (
    EVENT_KEYS,
    INGESTION_METADATA_SCHEMA,
    MALFORMED_RECORD_COLUMN,
    SOURCE_SCHEMAS,
)
from reconspark.utils.configuration import ReconciliationRules

EVENT_TYPES = ("capture", "refund")

# Settlements are signed, because refunds are settled as negative amounts.
SIGNED_AMOUNTS = {"settled_amount_cents"}

_INTEGER_PATTERN = r"^-?[0-9]+$"
# The offset is required, because a time without one is ambiguous.
_TIMESTAMP_PATTERN = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?"
    r"(Z|[+-][0-9]{2}:[0-9]{2})$"
)


class Outcome(StrEnum):
    """What happens to a Bronze record. Every record has exactly one outcome."""

    VALID = "valid"
    DUPLICATE = "duplicate"
    QUARANTINED = "quarantined"


class Reason(StrEnum):
    """Why a record is quarantined."""

    INVALID_SCHEMA = "INVALID_SCHEMA"
    MISSING_ORDER_ID = "MISSING_ORDER_ID"
    INVALID_AMOUNT = "INVALID_AMOUNT"
    INVALID_CURRENCY = "INVALID_CURRENCY"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    UNKNOWN_PROVIDER = "UNKNOWN_PROVIDER"
    INVALID_REFUND_REFERENCE = "INVALID_REFUND_REFERENCE"
    CONFLICTING_EVENT_ID = "CONFLICTING_EVENT_ID"
    CONFLICTING_PAYMENT_ID = "CONFLICTING_PAYMENT_ID"


REJECTED_RECORD_SCHEMA = StructType(
    [
        StructField("dataset", StringType(), nullable=False),
        StructField("event_key", StringType(), nullable=True),
        # The original column values as a JSON object.
        StructField("source_record", StringType(), nullable=False),
        StructField(MALFORMED_RECORD_COLUMN, StringType(), nullable=True),
        *INGESTION_METADATA_SCHEMA.fields,
    ]
)


def classify_records(bronze: DataFrame, dataset: str, rules: ReconciliationRules) -> DataFrame:
    """Add typed columns, an outcome and reason codes to Bronze records.

    The result has one row for each input row.
    """
    records = _convert(bronze, dataset, rules)
    records = _find_repeated_events(records)
    if dataset == "payments":
        records = _find_conflicting_payment_ids(records)
        records = _check_refund_references(records)
    return records.withColumn(
        "outcome",
        F.when(~_accepted(), Outcome.QUARANTINED.value)
        .when(F.col("copy_number") > 1, Outcome.DUPLICATE.value)
        .otherwise(Outcome.VALID.value),
    )


def valid_records(classified: DataFrame, dataset: str) -> DataFrame:
    """Return valid records with the typed columns and ingestion metadata."""
    columns = [*SOURCE_SCHEMAS[dataset].names, *INGESTION_METADATA_SCHEMA.names]
    return classified.where(F.col("outcome") == Outcome.VALID.value).select(*columns)


def duplicate_records(classified: DataFrame, dataset: str) -> DataFrame:
    """Return the removed copies of repeated events with their original values."""
    duplicates = classified.where(F.col("outcome") == Outcome.DUPLICATE.value)
    return duplicates.select(*_rejected_columns(dataset))


def quarantined_records(classified: DataFrame, dataset: str) -> DataFrame:
    """Return invalid records with their original values and reason codes."""
    quarantined = classified.where(F.col("outcome") == Outcome.QUARANTINED.value)
    return quarantined.select(*_rejected_columns(dataset), "reason_codes")


def _rejected_columns(dataset: str) -> list[Column]:
    source_columns = [F.col(f"source.{name}") for name in SOURCE_SCHEMAS[dataset].names]
    return [
        F.lit(dataset).alias("dataset"),
        F.col("event_key"),
        F.to_json(F.struct(*source_columns), {"ignoreNullFields": "false"}).alias("source_record"),
        F.col(f"source.{MALFORMED_RECORD_COLUMN}").alias(MALFORMED_RECORD_COLUMN),
        *[F.col(name) for name in INGESTION_METADATA_SCHEMA.names],
    ]


def _accepted() -> Column:
    return F.size("reason_codes") == 0


def _text(name: str) -> Column:
    """Return a source value, with blank text treated as missing."""
    return F.when(F.trim(name) != "", F.col(name))


def _convert(bronze: DataFrame, dataset: str, rules: ReconciliationRules) -> DataFrame:
    schema = SOURCE_SCHEMAS[dataset]
    # ANSI mode makes a failed cast raise, so values are matched first and cast with try_cast.
    typed = []
    for field in schema.fields:
        match field.dataType:
            case LongType():
                value = _parse(field.name, _INTEGER_PATTERN, "bigint")
            case TimestampType():
                value = _parse(field.name, _TIMESTAMP_PATTERN, "timestamp")
            case _:
                value = _text(field.name)
        typed.append(value.alias(field.name))

    return bronze.select(
        *typed,
        *INGESTION_METADATA_SCHEMA.names,
        _text(EVENT_KEYS[dataset]).alias("event_key"),
        F.struct(*schema.names, MALFORMED_RECORD_COLUMN).alias("source"),
        _record_reasons(schema, rules).alias("reason_codes"),
    )


def _parse(name: str, pattern: str, data_type: str) -> Column:
    return F.when(F.col(name).rlike(pattern), F.expr(f"try_cast({name} AS {data_type})"))


def _record_reasons(schema: StructType, rules: ReconciliationRules) -> Column:
    """Return the reasons that follow from a single record."""
    missing, invalid_amount, invalid_timestamp = [], [], []
    for field in schema.fields:
        present = _text(field.name).isNotNull()
        if not field.nullable and field.name != "order_id":
            missing.append(~present)
        if isinstance(field.dataType, LongType):
            value = _parse(field.name, _INTEGER_PATTERN, "bigint")
            invalid = value.isNull()
            if field.name not in SIGNED_AMOUNTS:
                invalid = invalid | (value < 0)
            invalid_amount.append(present & invalid)
        elif isinstance(field.dataType, TimestampType):
            value = _parse(field.name, _TIMESTAMP_PATTERN, "timestamp")
            invalid_timestamp.append(present & value.isNull())

    checks = {
        Reason.INVALID_SCHEMA: _any(missing),
        Reason.INVALID_AMOUNT: _any(invalid_amount),
        Reason.INVALID_CURRENCY: _text("currency") != rules.currency,
        Reason.INVALID_TIMESTAMP: _any(invalid_timestamp),
    }
    if "order_id" in schema.names:
        checks[Reason.MISSING_ORDER_ID] = _text("order_id").isNull()
    if "event_type" in schema.names:
        is_refund = F.col("event_type") == "refund"
        has_reference = _text("original_payment_id").isNotNull()
        checks[Reason.INVALID_SCHEMA] |= ~F.col("event_type").isin(*EVENT_TYPES)
        checks[Reason.INVALID_REFUND_REFERENCE] = is_refund != has_reference
        checks[Reason.UNKNOWN_PROVIDER] = ~F.col("provider").isin(*rules.settlement_sla_hours)

    # The columns of a malformed line cannot be trusted, so they are not checked further.
    return F.when(
        F.col(MALFORMED_RECORD_COLUMN).isNotNull(), F.array(F.lit(Reason.INVALID_SCHEMA.value))
    ).otherwise(
        F.array_compact(
            F.array(
                *[
                    F.when(checks[reason], F.lit(reason.value))
                    for reason in Reason
                    if reason in checks
                ]
            )
        )
    )


def _any(conditions: list[Column]) -> Column:
    return reduce(lambda left, right: left | right, conditions)


def _add_reason(records: DataFrame, condition: Column, reason: Reason) -> DataFrame:
    added = F.when(condition, F.array(F.lit(reason.value))).otherwise(
        F.array().cast("array<string>")
    )
    return records.withColumn("reason_codes", F.concat("reason_codes", added))


def _find_repeated_events(records: DataFrame) -> DataFrame:
    """Number identical copies of an event and reject events with different contents."""
    same_event = Window.partitionBy("event_key")
    records = records.withColumns(
        {
            "is_conflict": F.col("event_key").isNotNull()
            & ~F.min("source").over(same_event).eqNullSafe(F.max("source").over(same_event)),
            # The first delivery is kept. Copies within one batch are interchangeable.
            "copy_number": F.row_number().over(same_event.orderBy("ingestion_ts", "batch_id")),
        }
    )
    return _add_reason(records, F.col("is_conflict"), Reason.CONFLICTING_EVENT_ID).drop(
        "is_conflict"
    )


def _find_conflicting_payment_ids(records: DataFrame) -> DataFrame:
    """Reject payments whose identifier is shared by several otherwise accepted events."""
    same_payment = Window.partitionBy("payment_id")
    accepted_event = F.when(_accepted(), F.col("event_id"))
    records = records.withColumn(
        "is_conflict",
        _accepted()
        & (F.min(accepted_event).over(same_payment) != F.max(accepted_event).over(same_payment)),
    )
    return _add_reason(records, F.col("is_conflict"), Reason.CONFLICTING_PAYMENT_ID).drop(
        "is_conflict"
    )


def _check_refund_references(records: DataFrame) -> DataFrame:
    """Reject refunds of something other than a capture of the same order.

    A reference to an unknown payment is accepted, because the capture may
    arrive later. Accepted payment identifiers are unique at this point, so the
    join cannot add rows.
    """
    referenced = records.where(_accepted() & (F.col("copy_number") == 1)).select(
        F.col("payment_id").alias("referenced_id"),
        F.col("event_type").alias("referenced_type"),
        F.col("order_id").alias("referenced_order_id"),
    )
    joined = records.join(
        referenced, records["original_payment_id"] == referenced["referenced_id"], "left"
    )
    contradictory = _accepted() & (
        (F.col("referenced_type") != "capture")
        | (F.col("referenced_order_id") != F.col("order_id"))
    )
    return _add_reason(joined, contradictory, Reason.INVALID_REFUND_REFERENCE).drop(
        *referenced.columns
    )
