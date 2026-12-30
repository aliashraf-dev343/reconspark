import logging

import pytest

from reconspark.utils.logging import configure_logging, get_logger


@pytest.fixture(autouse=True)
def restore_logger():
    logger = logging.getLogger("reconspark")
    state = logger.handlers[:], logger.level, logger.propagate
    yield
    logger.handlers[:], logger.level, logger.propagate = state


def test_records_carry_run_context_and_fields(capsys):
    configure_logging()
    get_logger("run_001", "bronze").info("ingested", fields={"records": 100})
    line = capsys.readouterr().err.strip()
    assert line.endswith("INFO event=ingested run_id=run_001 stage=bronze records=100")
    assert "+00:00" in line.split()[0]


def test_values_with_spaces_and_newlines_stay_on_one_line(capsys):
    configure_logging()
    get_logger("run_001", "silver").warning("check", fields={"reason": 'bad "row"\nnext'})
    output = capsys.readouterr().err
    assert output.count("\n") == 1
    assert r'reason="bad \"row\"\nnext"' in output


def test_repeated_configuration_does_not_duplicate_output(capsys):
    configure_logging()
    configure_logging()
    get_logger("run_001", "gold").info("done")
    assert capsys.readouterr().err.count("event=done") == 1


def test_exceptions_are_recorded(capsys):
    configure_logging()
    try:
        raise ValueError("broken input")
    except ValueError:
        get_logger("run_001", "gold").exception("failed")
    output = capsys.readouterr().err
    assert output.count("\n") == 1
    assert "ValueError: broken input" in output
