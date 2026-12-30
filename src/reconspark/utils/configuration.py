"""Typed, validated configuration loaded from YAML files."""

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any

import yaml

_MEMORY_PATTERN = re.compile(r"[1-9]\d*[mg]", re.IGNORECASE)
_CURRENCY_PATTERN = re.compile(r"[A-Z]{3}")

SCENARIOS = (
    "missing_payment",
    "partial_payment",
    "overpayment",
    "duplicate_charge",
    "split_payment",
    "late_payment",
    "orphan_payment",
    "refund",
    "excess_refund",
    "missing_settlement",
    "settlement_mismatch",
    "late_settlement",
    "split_settlement",
    "orphan_settlement",
)


class ConfigurationError(ValueError):
    """Raised when a configuration file is missing, malformed or invalid."""


@dataclass(frozen=True)
class SparkSettings:
    """Machine-dependent Spark settings."""

    app_name: str
    master: str
    driver_memory: str
    shuffle_partitions: int
    ui_enabled: bool


@dataclass(frozen=True)
class ReconciliationRules:
    """Business rules applied when classifying reconciliation results."""

    rule_version: str
    currency: str
    payment_grace_period_hours: int
    settlement_sla_hours: Mapping[str, int]

    @property
    def fingerprint(self) -> str:
        """Identify the exact rules, even if rule_version was not increased after a change."""
        content = vars(self) | {"settlement_sla_hours": dict(self.settlement_sla_hours)}
        return hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()[:16]


@dataclass(frozen=True)
class GeneratorSettings:
    """Amount range and anomaly rates of the synthetic data."""

    min_amount_cents: int
    max_amount_cents: int
    duplicate_event_rate: float
    invalid_record_rate: float
    scenario_rates: Mapping[str, float]


def load_spark_settings(path: Path) -> SparkSettings:
    """Load and validate Spark settings."""
    section = _Section(_read_mapping(path), str(path))
    settings = SparkSettings(
        app_name=section.text("app_name"),
        master=section.text("master"),
        driver_memory=section.text("driver_memory"),
        shuffle_partitions=section.integer("shuffle_partitions", minimum=1),
        ui_enabled=section.boolean("ui_enabled"),
    )
    section.reject_unknown_keys()
    if not _MEMORY_PATTERN.fullmatch(settings.driver_memory):
        raise ConfigurationError(
            f"{path}: 'driver_memory' must look like '512m' or '2g', got {settings.driver_memory!r}"
        )
    return settings


def load_reconciliation_rules(path: Path) -> ReconciliationRules:
    """Load and validate reconciliation rules."""
    section = _Section(_read_mapping(path), str(path))
    rules = ReconciliationRules(
        rule_version=section.text("rule_version"),
        currency=section.text("currency"),
        payment_grace_period_hours=section.integer("payment_grace_period_hours", minimum=0),
        settlement_sla_hours=_parse_providers(section.required("providers"), str(path)),
    )
    section.reject_unknown_keys()
    if not _CURRENCY_PATTERN.fullmatch(rules.currency):
        raise ConfigurationError(
            f"{path}: 'currency' must be a three-letter uppercase code, got {rules.currency!r}"
        )
    return rules


def load_generator_settings(path: Path) -> GeneratorSettings:
    """Load and validate synthetic data settings."""
    section = _Section(_read_mapping(path), str(path))
    rates = section.required("scenario_rates")
    if not isinstance(rates, dict):
        raise ConfigurationError(f"{path}: 'scenario_rates' must be a mapping")
    unknown = sorted(str(name) for name in rates.keys() - set(SCENARIOS))
    if unknown:
        raise ConfigurationError(f"{path}: unknown scenarios: {', '.join(unknown)}")
    rates_section = _Section(rates, f"{path}: scenario_rates")
    settings = GeneratorSettings(
        # Smaller amounts could not be split, reduced or charged a fee meaningfully.
        min_amount_cents=section.integer("min_amount_cents", minimum=100),
        max_amount_cents=section.integer("max_amount_cents", minimum=100),
        duplicate_event_rate=section.rate("duplicate_event_rate"),
        invalid_record_rate=section.rate("invalid_record_rate"),
        # Fixed order, so that the order of keys in the file does not affect the data.
        scenario_rates=MappingProxyType(
            {name: rates_section.rate(name) for name in SCENARIOS if name in rates}
        ),
    )
    section.reject_unknown_keys()
    if settings.min_amount_cents > settings.max_amount_cents:
        raise ConfigurationError(f"{path}: 'min_amount_cents' exceeds 'max_amount_cents'")
    if sum(settings.scenario_rates.values()) > 1 + 1e-9:
        raise ConfigurationError(f"{path}: scenario rates add up to more than 1")
    return settings


def _parse_providers(entries: Any, source: str) -> Mapping[str, int]:
    if not isinstance(entries, list) or not entries:
        raise ConfigurationError(f"{source}: 'providers' must be a non-empty list")
    sla_hours: dict[str, int] = {}
    for index, entry in enumerate(entries):
        location = f"{source}: providers[{index}]"
        if not isinstance(entry, dict):
            raise ConfigurationError(f"{location} must be a mapping")
        section = _Section(entry, location)
        provider = section.text("provider")
        hours = section.integer("settlement_sla_hours", minimum=0)
        section.reject_unknown_keys()
        # A repeated provider would multiply payments when rules are joined.
        if provider in sla_hours:
            raise ConfigurationError(f"{location}: duplicate provider {provider!r}")
        sla_hours[provider] = hours
    return MappingProxyType(sla_hours)


def _read_mapping(path: Path) -> dict[str, Any]:
    try:
        content = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as error:
        raise ConfigurationError(f"Cannot read configuration file {path}: {error}") from error
    except yaml.YAMLError as error:
        raise ConfigurationError(f"{path} is not valid YAML: {error}") from error
    if not isinstance(content, dict):
        raise ConfigurationError(f"{path} must contain a mapping at the top level")
    return content


class _Section:
    """Typed access to one configuration mapping, tracking which keys were read."""

    def __init__(self, values: dict[str, Any], source: str) -> None:
        self._values = values
        self._source = source
        self._read_keys: set[str] = set()

    def required(self, key: str) -> Any:
        self._read_keys.add(key)
        if self._values.get(key) is None:
            raise ConfigurationError(f"{self._source}: missing required key '{key}'")
        return self._values[key]

    def text(self, key: str) -> str:
        value = self.required(key)
        if not isinstance(value, str) or not value.strip():
            raise ConfigurationError(f"{self._source}: '{key}' must be non-empty text")
        return value

    def integer(self, key: str, minimum: int) -> int:
        value = self.required(key)
        # bool is a subclass of int, so `true` would otherwise be accepted as 1.
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            raise ConfigurationError(
                f"{self._source}: '{key}' must be an integer of at least {minimum}, got {value!r}"
            )
        return value

    def rate(self, key: str) -> float:
        value = self.required(key)
        if isinstance(value, bool) or not isinstance(value, int | float) or not 0 <= value <= 1:
            raise ConfigurationError(
                f"{self._source}: '{key}' must be a number between 0 and 1, got {value!r}"
            )
        return float(value)

    def boolean(self, key: str) -> bool:
        value = self.required(key)
        if not isinstance(value, bool):
            raise ConfigurationError(f"{self._source}: '{key}' must be true or false")
        return value

    def reject_unknown_keys(self) -> None:
        unknown = sorted(str(key) for key in self._values.keys() - self._read_keys)
        if unknown:
            raise ConfigurationError(f"{self._source}: unknown keys: {', '.join(unknown)}")
