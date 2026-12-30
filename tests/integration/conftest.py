from datetime import UTC, datetime
from pathlib import Path

import pytest
from helpers import FIXTURES, ROOT, RULES, ingest_all

from reconspark.generators.dataset import GenerationRequest, generate_dataset
from reconspark.utils.configuration import SparkSettings, load_generator_settings
from reconspark.utils.spark_session import create_spark_session


@pytest.fixture(scope="session")
def spark():
    session = create_spark_session(
        SparkSettings(
            app_name="reconspark-tests",
            master="local[2]",
            driver_memory="1g",
            shuffle_partitions=2,
            ui_enabled=False,
        )
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def fixture_bronze(spark, tmp_path_factory) -> Path:
    """Both hand-written batches, ingested. Tests must not modify them."""
    bronze = tmp_path_factory.mktemp("fixture") / "bronze"
    ingest_all(spark, FIXTURES / "input", bronze)
    return bronze


@pytest.fixture(scope="session")
def generated(spark, tmp_path_factory) -> Path:
    """A generated dataset, ingested. Tests must not modify it."""
    data = tmp_path_factory.mktemp("generated")
    request = GenerationRequest(3000, 42, datetime(2026, 1, 1, tzinfo=UTC), days=10, batches=2)
    settings = load_generator_settings(ROOT / "configs" / "generator.yaml")
    generate_dataset(request, settings, RULES, data)
    ingest_all(spark, data / "landing", data / "bronze")
    return data
