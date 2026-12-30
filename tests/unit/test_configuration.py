from pathlib import Path

import pytest
import yaml

from reconspark.utils.configuration import (
    ConfigurationError,
    load_generator_settings,
    load_reconciliation_rules,
    load_spark_settings,
)

CONFIG_DIRECTORY = Path(__file__).parents[2] / "configs"

VALID_SPARK = {
    "app_name": "test",
    "master": "local[2]",
    "driver_memory": "1g",
    "shuffle_partitions": 2,
    "ui_enabled": False,
}
VALID_RULES = {
    "rule_version": "1.0.0",
    "currency": "USD",
    "payment_grace_period_hours": 24,
    "providers": [{"provider": "Stripe", "settlement_sla_hours": 48}],
}


@pytest.fixture
def write_yaml(tmp_path):
    def write(content) -> Path:
        path = tmp_path / "config.yaml"
        path.write_text(yaml.safe_dump(content), encoding="utf-8")
        return path

    return write


def test_repository_configuration_is_valid():
    settings = load_spark_settings(CONFIG_DIRECTORY / "spark.yaml")
    rules = load_reconciliation_rules(CONFIG_DIRECTORY / "reconciliation_rules.yaml")
    assert settings.master == "local[4]"
    assert rules.currency == "USD"
    assert rules.payment_grace_period_hours == 24
    assert dict(rules.settlement_sla_hours) == {"Stripe": 48, "PayPal": 72, "Adyen": 48}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"shuffle_partitions": 0}, "at least 1"),
        ({"shuffle_partitions": True}, "at least 1"),
        ({"shuffle_partitions": 2.5}, "at least 1"),
        ({"driver_memory": "lots"}, "driver_memory"),
        ({"ui_enabled": "yes please"}, "true or false"),
        ({"master": " "}, "non-empty text"),
        ({"master": None}, "missing required key 'master'"),
        ({"shufle_partitions": 4}, "unknown keys: shufle_partitions"),
    ],
)
def test_invalid_spark_settings_are_rejected(write_yaml, change, message):
    with pytest.raises(ConfigurationError, match=message):
        load_spark_settings(write_yaml(VALID_SPARK | change))


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"currency": "usd"}, "three-letter uppercase"),
        ({"payment_grace_period_hours": -1}, "at least 0"),
        ({"providers": []}, "non-empty list"),
        ({"providers": ["Stripe"]}, r"providers\[0\] must be a mapping"),
        ({"providers": VALID_RULES["providers"] * 2}, "duplicate provider 'Stripe'"),
        ({"providers": [{"provider": "Stripe"}]}, "missing required key 'settlement_sla_hours'"),
        ({"rule_version": 1.0}, "non-empty text"),
        ({"tolerance": 5}, "unknown keys: tolerance"),
    ],
)
def test_invalid_rules_are_rejected(write_yaml, change, message):
    with pytest.raises(ConfigurationError, match=message):
        load_reconciliation_rules(write_yaml(VALID_RULES | change))


def test_rules_fingerprint_identifies_the_contents(write_yaml):
    original = load_reconciliation_rules(write_yaml(VALID_RULES)).fingerprint
    assert load_reconciliation_rules(write_yaml(VALID_RULES)).fingerprint == original
    changed = VALID_RULES | {"payment_grace_period_hours": 25}
    assert load_reconciliation_rules(write_yaml(changed)).fingerprint != original


def test_missing_file_is_reported(tmp_path):
    with pytest.raises(ConfigurationError, match="Cannot read configuration file"):
        load_spark_settings(tmp_path / "absent.yaml")


@pytest.mark.parametrize(
    ("text", "message"), [("a: [1", "not valid YAML"), ("- a", "mapping"), ("", "mapping")]
)
def test_malformed_file_is_reported(tmp_path, text, message):
    path = tmp_path / "broken.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigurationError, match=message):
        load_spark_settings(path)


VALID_GENERATOR = {
    "min_amount_cents": 500,
    "max_amount_cents": 1000,
    "duplicate_event_rate": 0.1,
    "invalid_record_rate": 0,
    "scenario_rates": {"refund": 0.5},
}


def test_scenario_order_in_the_file_does_not_matter(write_yaml):
    rates = {"refund": 0.1, "missing_payment": 0.2}
    path = write_yaml(VALID_GENERATOR | {"scenario_rates": rates})
    loaded = load_generator_settings(path).scenario_rates
    assert list(loaded.items()) == [("missing_payment", 0.2), ("refund", 0.1)]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"min_amount_cents": 50}, "at least 100"),
        ({"min_amount_cents": 2000}, "exceeds"),
        ({"duplicate_event_rate": 1.5}, "between 0 and 1"),
        ({"invalid_record_rate": True}, "between 0 and 1"),
        ({"scenario_rates": {"refund": 0.6, "overpayment": 0.6}}, "more than 1"),
        ({"scenario_rates": {"typo": 0.1}}, "unknown scenarios: typo"),
        ({"scenario_rates": []}, "must be a mapping"),
        ({"extra": 1}, "unknown keys: extra"),
    ],
)
def test_invalid_generator_settings_are_rejected(write_yaml, change, message):
    with pytest.raises(ConfigurationError, match=message):
        load_generator_settings(write_yaml(VALID_GENERATOR | change))
