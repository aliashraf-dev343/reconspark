"""Explicit data contracts for the source datasets.

Each source has a typed schema, which describes validated data, and a raw schema
with the same columns read as text. Reading raw files as text keeps values that
cannot be converted, so they can be quarantined with their original content.
"""

from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("order_ts", TimestampType(), nullable=False),
        StructField("expected_amount_cents", LongType(), nullable=False),
        StructField("currency", StringType(), nullable=False),
    ]
)

PAYMENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("payment_id", StringType(), nullable=False),
        StructField("order_id", StringType(), nullable=False),
        StructField("provider", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("amount_cents", LongType(), nullable=False),
        StructField("fee_cents", LongType(), nullable=False),
        StructField("event_ts", TimestampType(), nullable=False),
        # Present only on refunds.
        StructField("original_payment_id", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=False),
    ]
)

SETTLEMENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("settlement_id", StringType(), nullable=False),
        StructField("payment_id", StringType(), nullable=False),
        StructField("settled_amount_cents", LongType(), nullable=False),
        StructField("settlement_ts", TimestampType(), nullable=False),
        StructField("currency", StringType(), nullable=False),
    ]
)

PROVIDER_RULES_SCHEMA = StructType(
    [
        StructField("provider", StringType(), nullable=False),
        StructField("settlement_sla_hours", IntegerType(), nullable=False),
    ]
)

INGESTION_METADATA_SCHEMA = StructType(
    [
        StructField("ingestion_ts", TimestampType(), nullable=False),
        StructField("batch_id", StringType(), nullable=False),
        StructField("source_file", StringType(), nullable=False),
    ]
)

SOURCE_SCHEMAS: dict[str, StructType] = {
    "orders": ORDERS_SCHEMA,
    "payments": PAYMENTS_SCHEMA,
    "settlements": SETTLEMENTS_SCHEMA,
}

# The column that identifies a delivery of a record. Orders are immutable and
# carry no event identifier, so order_id takes that role.
EVENT_KEYS: dict[str, str] = {
    "orders": "order_id",
    "payments": "event_id",
    "settlements": "event_id",
}


def raw_schema(typed_schema: StructType) -> StructType:
    """Return the typed schema's columns as nullable strings, in the same order."""
    return StructType(
        [StructField(field.name, StringType(), nullable=True) for field in typed_schema.fields]
    )


def with_ingestion_metadata(schema: StructType) -> StructType:
    """Return the schema followed by the ingestion metadata columns."""
    return StructType(schema.fields + INGESTION_METADATA_SCHEMA.fields)


# Holds the complete source line when it does not have the expected number of columns.
MALFORMED_RECORD_COLUMN = "_corrupt_record"


def bronze_schema(typed_schema: StructType) -> StructType:
    """Return the schema of ingested records: source text, malformed line and metadata."""
    malformed = StructField(MALFORMED_RECORD_COLUMN, StringType(), nullable=True)
    return with_ingestion_metadata(StructType([*raw_schema(typed_schema).fields, malformed]))
