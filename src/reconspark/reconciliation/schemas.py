"""Data contracts of the Gold datasets."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

RATE_TYPE = DecimalType(7, 6)


def _fields(data_type: DataType, *names: str, nullable: bool = False) -> list[StructField]:
    return [StructField(name, data_type, nullable) for name in names]


_LINEAGE = [
    *_fields(StringType(), "source_batch_id", "source_file"),
    *_fields(StringType(), "run_id"),
    *_fields(TimestampType(), "as_of_ts"),
    *_fields(StringType(), "rule_version"),
]
_RUN = _LINEAGE[2:]
RUN_COLUMNS = [field.name for field in _RUN]

ORDER_RECONCILIATION_SCHEMA = StructType(
    [
        *_fields(StringType(), "order_id", "customer_id"),
        *_fields(TimestampType(), "order_ts"),
        *_fields(DateType(), "order_date"),
        *_fields(StringType(), "currency"),
        *_fields(
            LongType(),
            "expected_amount_cents",
            "captured_amount_cents",
            "refunded_amount_cents",
            "payment_variance_cents",
            "absolute_exposure_cents",
        ),
        *_fields(TimestampType(), "payment_deadline_ts"),
        *_fields(StringType(), "status"),
        *_fields(BooleanType(), "suspected_duplicate_charge"),
        *_fields(ArrayType(StringType()), "payment_ids"),
        *_LINEAGE,
    ]
)

SETTLEMENT_RECONCILIATION_SCHEMA = StructType(
    [
        *_fields(StringType(), "payment_id", "order_id", "provider", "event_type"),
        *_fields(StringType(), "original_payment_id", nullable=True),
        *_fields(TimestampType(), "event_ts"),
        *_fields(DateType(), "payment_date"),
        *_fields(StringType(), "currency"),
        *_fields(
            LongType(),
            "signed_amount_cents",
            "fee_cents",
            "expected_settlement_cents",
            "actual_settlement_cents",
            "settlement_variance_cents",
            "absolute_exposure_cents",
        ),
        *_fields(TimestampType(), "settlement_deadline_ts"),
        *_fields(StringType(), "status"),
        *_fields(BooleanType(), "refund_exceeds_capture", "refund_capture_unresolved"),
        *_fields(ArrayType(StringType()), "settlement_ids"),
        *_LINEAGE,
    ]
)

ORPHAN_PAYMENTS_SCHEMA = StructType(
    [
        *_fields(StringType(), "payment_id", "order_id", "provider", "event_type"),
        *_fields(TimestampType(), "event_ts"),
        *_fields(DateType(), "payment_date"),
        *_fields(LongType(), "amount_cents"),
        *_fields(StringType(), "status"),
        *_LINEAGE,
    ]
)

ORPHAN_SETTLEMENTS_SCHEMA = StructType(
    [
        *_fields(StringType(), "event_id", "settlement_id", "payment_id"),
        *_fields(TimestampType(), "settlement_ts"),
        *_fields(DateType(), "settlement_date"),
        *_fields(LongType(), "settled_amount_cents"),
        *_fields(StringType(), "status"),
        *_LINEAGE,
    ]
)

ORDER_METRICS = [
    *_fields(
        LongType(),
        "order_count",
        "expected_amount_cents",
        "order_captured_amount_cents",
        "matched_order_count",
        "pending_order_count",
        "discrepant_order_count",
        "payment_exposure_cents",
        "pending_payment_cents",
    )
]
SETTLEMENT_METRICS = [
    *_fields(
        LongType(),
        "payment_count",
        "captured_amount_cents",
        "refunded_amount_cents",
        "fee_cents",
        "expected_settlement_cents",
        "actual_settlement_cents",
        "matched_settlement_count",
        "pending_settlement_count",
        "discrepant_settlement_count",
        "settlement_exposure_cents",
        "pending_settlement_cents",
    )
]
ORPHAN_METRICS = [
    *_fields(
        LongType(),
        "orphan_payment_count",
        "orphan_settlement_count",
        "orphan_settlement_cents",
    )
]

DAILY_METRICS_SCHEMA = StructType(
    [
        *_fields(DateType(), "metric_date"),
        *ORDER_METRICS,
        *_fields(RATE_TYPE, "order_reconciliation_rate", nullable=True),
        *SETTLEMENT_METRICS,
        *_fields(RATE_TYPE, "settlement_reconciliation_rate", nullable=True),
        *ORPHAN_METRICS,
        *_RUN,
    ]
)

STATUS_METRICS_SCHEMA = StructType(
    [
        *_fields(StringType(), "reconciliation"),
        *_fields(DateType(), "metric_date"),
        # Orders have no provider.
        *_fields(StringType(), "provider", nullable=True),
        *_fields(StringType(), "status"),
        *_fields(
            LongType(),
            "record_count",
            "captured_amount_cents",
            "refunded_amount_cents",
            "expected_cents",
            "actual_cents",
            "absolute_exposure_cents",
        ),
        *_RUN,
    ]
)

PROVIDER_METRICS_SCHEMA = StructType(
    [
        *_fields(StringType(), "provider"),
        *SETTLEMENT_METRICS,
        *_fields(RATE_TYPE, "settlement_reconciliation_rate", nullable=True),
        *_RUN,
    ]
)
