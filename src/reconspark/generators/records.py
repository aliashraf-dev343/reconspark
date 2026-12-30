"""Source records as produced by the generator.

Field names and order match the data contracts. Times are epoch seconds until
they are written, which keeps date arithmetic exact and fast.
"""

from datetime import UTC, datetime
from typing import NamedTuple


class Order(NamedTuple):
    order_id: str
    customer_id: str
    order_ts: int
    expected_amount_cents: int
    currency: str


class Payment(NamedTuple):
    event_id: str
    payment_id: str
    order_id: str
    provider: str
    event_type: str
    amount_cents: int
    fee_cents: int
    event_ts: int
    original_payment_id: str
    currency: str


class Settlement(NamedTuple):
    event_id: str
    settlement_id: str
    payment_id: str
    settled_amount_cents: int
    settlement_ts: int
    currency: str


Record = Order | Payment | Settlement

DATASET_BY_TYPE: dict[type, str] = {
    Order: "orders",
    Payment: "payments",
    Settlement: "settlements",
}


def format_timestamp(epoch_seconds: int) -> str:
    """Format epoch seconds as an ISO 8601 UTC timestamp."""
    # Slicing isoformat() is several times faster than strftime().
    return datetime.fromtimestamp(epoch_seconds, UTC).isoformat()[:19] + "Z"


def to_row(record: Record) -> tuple[str | int, ...]:
    """Return the record's CSV values."""
    match record:
        case Order():
            return record._replace(order_ts=format_timestamp(record.order_ts))
        case Payment():
            return record._replace(event_ts=format_timestamp(record.event_ts))
        case Settlement():
            return record._replace(settlement_ts=format_timestamp(record.settlement_ts))
