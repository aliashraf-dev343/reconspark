"""Expected reconciliation results for synthetic records.

This is a test oracle written in plain Python, deliberately independent of the
Spark implementation. The reconciliation engine must not import this module or
read its output.
"""

from collections import defaultdict
from collections.abc import Iterable
from typing import NamedTuple

from reconspark.generators.records import Order, Payment, Settlement
from reconspark.utils.configuration import ReconciliationRules


class ExpectedOrder(NamedTuple):
    order_id: str
    expected_amount_cents: int
    captured_amount_cents: int
    refunded_amount_cents: int
    payment_variance_cents: int
    status: str
    suspected_duplicate_charge: str


class ExpectedSettlement(NamedTuple):
    payment_id: str
    signed_amount_cents: int
    fee_cents: int
    expected_settlement_cents: int
    actual_settlement_cents: int
    settlement_variance_cents: int
    status: str
    refund_exceeds_capture: str
    refund_capture_unresolved: str


class ExpectedOrphan(NamedTuple):
    record_id: str
    missing_parent_id: str
    amount_cents: int
    status: str


class ExpectedResults(NamedTuple):
    orders: list[ExpectedOrder]
    settlements: list[ExpectedSettlement]
    orphans: list[ExpectedOrphan]


def expected_results(
    orders: Iterable[Order],
    payments: Iterable[Payment],
    settlements: Iterable[Settlement],
    as_of: int,
    rules: ReconciliationRules,
) -> ExpectedResults:
    """Reconcile valid, deduplicated records as of a point in time."""
    orders_by_id = {order.order_id: order for order in orders}
    payments_by_id = {payment.payment_id: payment for payment in payments}
    captures: dict[str, list[Payment]] = defaultdict(list)
    refunded_by_order: dict[str, int] = defaultdict(int)
    refunded_by_capture: dict[str, int] = defaultdict(int)
    for payment in payments_by_id.values():
        if payment.event_type == "capture":
            captures[payment.order_id].append(payment)
        else:
            refunded_by_order[payment.order_id] += payment.amount_cents
            refunded_by_capture[payment.original_payment_id] += payment.amount_cents

    orphans = [
        ExpectedOrphan(payment.payment_id, payment.order_id, payment.amount_cents, "ORPHAN_PAYMENT")
        for payment in payments_by_id.values()
        if payment.order_id not in orders_by_id
    ]
    allocations: dict[str, list[int]] = defaultdict(list)
    for settlement in settlements:
        allocations[settlement.payment_id].append(settlement.settled_amount_cents)
        if settlement.payment_id not in payments_by_id:
            orphans.append(
                ExpectedOrphan(
                    settlement.settlement_id,
                    settlement.payment_id,
                    settlement.settled_amount_cents,
                    "ORPHAN_SETTLEMENT",
                )
            )

    order_results = [
        _expected_order(
            order,
            captures.get(order.order_id, []),
            refunded_by_order.get(order.order_id, 0),
            as_of,
            rules,
        )
        for order in orders_by_id.values()
    ]
    settlement_results = []
    for payment in payments_by_id.values():
        is_refund = payment.event_type == "refund"
        capture = payments_by_id.get(payment.original_payment_id) if is_refund else None
        exceeds = (
            capture is not None
            and refunded_by_capture[payment.original_payment_id] > capture.amount_cents
        )
        settlement_results.append(
            _expected_settlement(
                payment,
                allocations.get(payment.payment_id, []),
                exceeds,
                is_refund and capture is None,
                as_of,
                rules,
            )
        )
    return ExpectedResults(order_results, settlement_results, orphans)


def _expected_order(
    order: Order, captures: list[Payment], refunded: int, as_of: int, rules: ReconciliationRules
) -> ExpectedOrder:
    captured = sum(capture.amount_cents for capture in captures)
    variance = order.expected_amount_cents - captured
    deadline = order.order_ts + rules.payment_grace_period_hours * 3600
    if variance == 0:
        status = "MATCHED"
    elif variance < 0:
        status = "OVERPAYMENT"
    elif as_of <= deadline:
        status = "PENDING_PAYMENT"
    elif captured == 0:
        status = "MISSING_PAYMENT"
    else:
        status = "PARTIAL_PAYMENT"
    charges = [(capture.provider, capture.amount_cents) for capture in captures]
    repeated_charge = variance < 0 and len(set(charges)) < len(charges)
    return ExpectedOrder(
        order.order_id,
        order.expected_amount_cents,
        captured,
        refunded,
        variance,
        status,
        _flag(repeated_charge),
    )


def _expected_settlement(
    payment: Payment,
    allocations: list[int],
    refund_exceeds_capture: bool,
    refund_capture_unresolved: bool,
    as_of: int,
    rules: ReconciliationRules,
) -> ExpectedSettlement:
    signed = -payment.amount_cents if payment.event_type == "refund" else payment.amount_cents
    expected = signed - payment.fee_cents
    actual = sum(allocations)
    variance = expected - actual
    deadline = payment.event_ts + rules.settlement_sla_hours[payment.provider] * 3600
    is_incomplete = variance * expected > 0
    if variance == 0:
        status = "MATCHED"
    elif not is_incomplete:
        status = "SETTLEMENT_MISMATCH"
    elif as_of <= deadline:
        status = "PENDING_SETTLEMENT"
    elif allocations:
        status = "SETTLEMENT_MISMATCH"
    else:
        status = "MISSING_SETTLEMENT"
    return ExpectedSettlement(
        payment.payment_id,
        signed,
        payment.fee_cents,
        expected,
        actual,
        variance,
        status,
        _flag(refund_exceeds_capture),
        _flag(refund_capture_unresolved),
    )


def _flag(value: bool) -> str:
    return "true" if value else "false"
