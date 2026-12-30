import pytest
from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    FloatType,
    LongType,
    StringType,
    TimestampType,
)

from reconspark.transformations.schemas import (
    EVENT_KEYS,
    INGESTION_METADATA_SCHEMA,
    PROVIDER_RULES_SCHEMA,
    SOURCE_SCHEMAS,
    raw_schema,
    with_ingestion_metadata,
)

ALL_TYPED_SCHEMAS = {
    **SOURCE_SCHEMAS,
    "provider_rules": PROVIDER_RULES_SCHEMA,
    "ingestion_metadata": INGESTION_METADATA_SCHEMA,
}


@pytest.mark.parametrize("name", ALL_TYPED_SCHEMAS)
def test_no_column_uses_a_fractional_type(name):
    fractional = (FloatType, DoubleType, DecimalType)
    assert not [
        field.name
        for field in ALL_TYPED_SCHEMAS[name].fields
        if isinstance(field.dataType, fractional)
    ]


@pytest.mark.parametrize(
    ("name", "money_columns"),
    [
        ("orders", {"expected_amount_cents"}),
        ("payments", {"amount_cents", "fee_cents"}),
        ("settlements", {"settled_amount_cents"}),
    ],
)
def test_money_columns_are_long_and_named_in_cents(name, money_columns):
    schema = SOURCE_SCHEMAS[name]
    long_columns = {field.name for field in schema.fields if isinstance(field.dataType, LongType)}
    cents_columns = {field.name for field in schema.fields if field.name.endswith("_cents")}
    assert long_columns == cents_columns == money_columns


@pytest.mark.parametrize("name", ALL_TYPED_SCHEMAS)
def test_timestamp_columns_use_timestamp_type(name):
    for field in ALL_TYPED_SCHEMAS[name].fields:
        assert field.name.endswith("_ts") == isinstance(field.dataType, TimestampType)


def test_original_payment_id_is_the_only_optional_source_column():
    optional = {
        (name, field.name)
        for name, schema in SOURCE_SCHEMAS.items()
        for field in schema.fields
        if field.nullable
    }
    assert optional == {("payments", "original_payment_id")}


@pytest.mark.parametrize("name", SOURCE_SCHEMAS)
def test_raw_schema_keeps_columns_and_order_as_nullable_text(name):
    raw = raw_schema(SOURCE_SCHEMAS[name])
    assert raw.names == SOURCE_SCHEMAS[name].names
    assert all(isinstance(field.dataType, StringType) and field.nullable for field in raw.fields)


@pytest.mark.parametrize("name", SOURCE_SCHEMAS)
def test_metadata_is_appended_without_changing_the_source_schema(name):
    original_names = list(SOURCE_SCHEMAS[name].names)
    combined = with_ingestion_metadata(SOURCE_SCHEMAS[name])
    assert combined.names == [*original_names, "ingestion_ts", "batch_id", "source_file"]
    assert SOURCE_SCHEMAS[name].names == original_names


def test_event_keys_are_required_columns():
    assert EVENT_KEYS.keys() == SOURCE_SCHEMAS.keys()
    for name, key in EVENT_KEYS.items():
        assert not SOURCE_SCHEMAS[name][key].nullable
