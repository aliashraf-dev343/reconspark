import pytest

from reconspark.transformations.schemas import PROVIDER_RULES_SCHEMA, raw_schema
from reconspark.validation.data_quality import (
    DataQualityError,
    check_all_records_accounted_for,
    check_contract,
)


def check(spark, rows, schema="provider string, settlement_sla_hours int") -> int:
    records = spark.createDataFrame(rows, schema)
    return check_contract(records, "rules", PROVIDER_RULES_SCHEMA, "provider")


def test_valid_records_are_counted(spark):
    assert check(spark, [("A", 1), ("B", 2)]) == 2
    assert check(spark, []) == 0


def test_violations_are_reported(spark):
    with pytest.raises(DataQualityError, match="missing in settlement_sla_hours"):
        check(spark, [("A", None)])
    with pytest.raises(DataQualityError, match="2 rows share 1 values of provider"):
        check(spark, [("A", 1), ("A", 2)])
    with pytest.raises(DataQualityError, match="do not match the contract"):
        check(spark, [("A", "1")], raw_schema(PROVIDER_RULES_SCHEMA))


def test_every_record_needs_an_outcome():
    check_all_records_accounted_for("orders", 3, {"valid": 2, "duplicate": 1})
    with pytest.raises(DataQualityError, match="received 4 records but found 3"):
        check_all_records_accounted_for("orders", 4, {"valid": 2, "duplicate": 1})
