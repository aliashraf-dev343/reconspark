"""Structured key=value logging."""

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

_LOGGER_NAME = "reconspark"


class KeyValueFormatter(logging.Formatter):
    """Format records as a UTC timestamp, a level and key=value pairs."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds")
        fields: dict[str, Any] = {"event": record.getMessage()}
        fields.update(getattr(record, "fields", {}))
        if record.exc_info:
            fields["error"] = self.formatException(record.exc_info)
        pairs = " ".join(f"{key}={_format_value(value)}" for key, value in fields.items())
        return f"{timestamp} {record.levelname} {pairs}"


def configure_logging(level: int = logging.INFO) -> None:
    """Send application logs to stderr. Calling it again does not duplicate output."""
    logger = logging.getLogger(_LOGGER_NAME)
    logger.setLevel(level)
    logger.propagate = False
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(KeyValueFormatter())
    logger.handlers[:] = [handler]


def get_logger(run_id: str, stage: str) -> logging.LoggerAdapter:
    """Return a logger that attaches the run and stage to every record."""
    return _RunLogger(logging.getLogger(_LOGGER_NAME), {"run_id": run_id, "stage": stage})


class _RunLogger(logging.LoggerAdapter):
    """Accept structured values through a `fields` keyword argument."""

    def process(self, msg: Any, kwargs: Any) -> tuple[Any, Any]:
        fields = {**self.extra, **kwargs.pop("fields", {})}
        kwargs["extra"] = {**kwargs.get("extra", {}), "fields": fields}
        return msg, kwargs


def _format_value(value: Any) -> str:
    text = str(value)
    # Quoting keeps each record on one line and each value unambiguous to parse.
    if not text or any(character.isspace() or character in '="' for character in text):
        return json.dumps(text, ensure_ascii=False)
    return text
