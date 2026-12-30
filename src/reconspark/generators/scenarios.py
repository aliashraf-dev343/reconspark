"""Construction of the records that belong to one synthetic order."""

import random
from collections.abc import Mapping
from dataclasses import dataclass, field
from itertools import accumulate

from reconspark.generators.records import Order, Payment, Record, Settlement, to_row
from reconspark.utils.configuration import GeneratorSettings, ReconciliationRules

HOUR = 3600
DAY = 24 * HOUR


@dataclass(frozen=True)
class Delivery:
    """A valid record and the time at which its source system delivers it."""

    arrival_ts: int
    record: Record


@dataclass(frozen=True)
class InvalidDelivery:
    """Rows that must be quarantined, all with the same event key and reason."""

    arrival_ts: int
    dataset: str
    event_key: str
    reason_code: str
    rows: tuple[tuple[str | int, ...], ...]


@dataclass
class OrderGroup:
    """Everything the source systems deliver because of one order."""

    deliveries: list[Delivery] = field(default_factory=list)
    repeated: list[Delivery] = field(default_factory=list)
    invalid: list[InvalidDelivery] = field(default_factory=list)


class OrderGroupFactory:
    """Builds order groups from a single seeded random stream."""

    def __init__(
        self,
        seed: int,
        window_start: int,
        window_end: int,
        settings: GeneratorSettings,
        rules: ReconciliationRules,
    ) -> None:
        self._random = random.Random(seed)
        self._start = window_start
        self._end = window_end
        self._settings = settings
        self._currency = rules.currency
        self._sla_hours: Mapping[str, int] = rules.settlement_sla_hours
        self._providers = sorted(rules.settlement_sla_hours)
        self._scenarios = list(settings.scenario_rates)
        self._thresholds = list(accumulate(settings.scenario_rates.values()))

    def create(self, number: int) -> OrderGroup:
        """Create the group for one order. Groups must be created in ascending order."""
        rng = self._random
        key = f"{number:09d}"
        scenario = self._draw_scenario()
        amount = rng.randint(self._settings.min_amount_cents, self._settings.max_amount_cents)
        provider = rng.choice(self._providers)
        order = Order(
            order_id=f"ORD-{key}",
            customer_id=f"CUS-{rng.randrange(1_000_000):06d}",
            order_ts=rng.randrange(self._start, self._end),
            expected_amount_cents=amount,
            currency=self._currency,
        )

        group = OrderGroup()
        if scenario != "orphan_payment":
            group.deliveries.append(Delivery(order.order_ts, order))
        payments = self._payments(key, order, provider, scenario)
        payment_delay = rng.randint(DAY, 3 * DAY) if scenario == "late_payment" else 0
        for payment in payments:
            group.deliveries.append(Delivery(payment.event_ts + payment_delay, payment))
            if scenario != "missing_settlement":
                for settlement in self._settlements(payment, scenario):
                    group.deliveries.append(Delivery(settlement.settlement_ts, settlement))
        if scenario == "orphan_settlement":
            orphan = self._settlement(f"PAY-{key}-X", 1, amount, order.order_ts + HOUR)
            group.deliveries.append(Delivery(orphan.settlement_ts, orphan))

        # Records that arrive after the window have not been delivered yet.
        group.deliveries = [item for item in group.deliveries if item.arrival_ts < self._end]
        if group.deliveries and rng.random() < self._settings.duplicate_event_rate:
            original = rng.choice(group.deliveries)
            arrival = original.arrival_ts + rng.randrange(2 * DAY)
            if arrival < self._end:
                group.repeated.append(Delivery(arrival, original.record))
        if rng.random() < self._settings.invalid_record_rate:
            group.invalid.extend(self._invalid(key, order, provider))
        return group

    def _draw_scenario(self) -> str:
        draw = self._random.random()
        for scenario, threshold in zip(self._scenarios, self._thresholds, strict=True):
            if draw < threshold:
                return scenario
        return "normal"

    def _payments(self, key: str, order: Order, provider: str, scenario: str) -> list[Payment]:
        rng = self._random
        amount = order.expected_amount_cents
        paid_at = order.order_ts + rng.randint(30, 1800)

        match scenario:
            case "missing_payment":
                amounts = []
            case "partial_payment":
                amounts = [amount * rng.randint(20, 90) // 100]
            case "overpayment":
                amounts = [amount + amount * rng.randint(1, 20) // 100]
            case "duplicate_charge":
                amounts = [amount, amount]
            case "split_payment":
                first = amount * rng.randint(20, 80) // 100
                amounts = [first, amount - first]
            case _:
                amounts = [amount]
        payments = [
            self._payment(key, order, provider, "capture", index, captured, paid_at + 60 * index)
            for index, captured in enumerate(amounts, start=1)
        ]

        if scenario == "refund":
            refunds = [amount * rng.choice((25, 50, 100)) // 100]
        elif scenario == "excess_refund":
            refunds = [amount * 60 // 100] * 2
        else:
            refunds = []
        refunded_at = paid_at + rng.randint(HOUR, 3 * DAY) if refunds else 0
        for index, refunded in enumerate(refunds, start=1):
            refund_ts = refunded_at + HOUR * index
            payments.append(
                self._payment(key, order, provider, "refund", index, refunded, refund_ts)
            )
        return payments

    def _payment(
        self,
        key: str,
        order: Order,
        provider: str,
        event_type: str,
        index: int,
        amount: int,
        event_ts: int,
    ) -> Payment:
        is_refund = event_type == "refund"
        payment_id = f"{'REF' if is_refund else 'PAY'}-{key}-{index}"
        return Payment(
            event_id=f"EVT-{payment_id}",
            payment_id=payment_id,
            order_id=order.order_id,
            provider=provider,
            event_type=event_type,
            amount_cents=amount,
            # Synthetic fee of 2.9% plus 30 cents, rounded down.
            fee_cents=0 if is_refund else amount * 29 // 1000 + 30,
            event_ts=event_ts,
            original_payment_id=f"PAY-{key}-1" if is_refund else "",
            currency=self._currency,
        )

    def _settlements(self, payment: Payment, scenario: str) -> list[Settlement]:
        rng = self._random
        sign = -1 if payment.event_type == "refund" else 1
        amount = sign * payment.amount_cents - payment.fee_cents
        sla = self._sla_hours[payment.provider] * HOUR
        if scenario == "late_settlement":
            settled_at = payment.event_ts + sla + rng.randint(HOUR, 3 * DAY)
        else:
            settled_at = payment.event_ts + rng.randint(0, sla * 9 // 10)

        if scenario == "settlement_mismatch":
            difference = max(1, amount * rng.randint(1, 10) // 100)
            # Most mismatches are shortfalls; some are excess settlements.
            amount += difference if rng.random() < 0.25 else -difference
        if scenario == "split_settlement":
            first = amount * rng.randint(20, 80) // 100
            return [
                self._settlement(payment.payment_id, 1, first, settled_at),
                self._settlement(payment.payment_id, 2, amount - first, settled_at),
            ]
        return [self._settlement(payment.payment_id, 1, amount, settled_at)]

    def _settlement(
        self, payment_id: str, index: int, amount: int, settlement_ts: int
    ) -> Settlement:
        settlement_id = f"SET-{payment_id}-{index}"
        return Settlement(
            event_id=f"EVT-{settlement_id}",
            settlement_id=settlement_id,
            payment_id=payment_id,
            settled_amount_cents=amount,
            settlement_ts=settlement_ts,
            currency=self._currency,
        )

    def _invalid(self, key: str, order: Order, provider: str) -> list[InvalidDelivery]:
        """Create additional invalid rows, so that the order's valid records are unaffected."""
        arrival = order.order_ts
        base = self._payment(
            f"{key}-BAD", order, provider, "capture", 1, order.expected_amount_cents, arrival
        )
        row = Payment(*to_row(base))

        def payments(reason: str, *rows: tuple[str | int, ...]) -> InvalidDelivery:
            return InvalidDelivery(arrival, "payments", str(rows[0][0]), reason, rows)

        match self._random.randrange(10):
            case 0:
                bad_order = Order(*to_row(order))._replace(
                    order_id=f"{order.order_id}-BAD", currency="XXX"
                )
                return [
                    InvalidDelivery(
                        arrival, "orders", bad_order.order_id, "INVALID_CURRENCY", (bad_order,)
                    )
                ]
            case 1:
                return [payments("MISSING_ORDER_ID", row._replace(order_id=""))]
            case 2:
                return [payments("INVALID_AMOUNT", row._replace(amount_cents=-row.amount_cents))]
            case 3:
                return [payments("INVALID_AMOUNT", row._replace(amount_cents="12.50"))]
            case 4:
                return [payments("INVALID_TIMESTAMP", row._replace(event_ts="not-a-timestamp"))]
            case 5:
                changed = row._replace(amount_cents=row.amount_cents + 1)
                return [payments("CONFLICTING_EVENT_ID", row, changed)]
            case 6:
                other = row._replace(event_id=f"{row.event_id}-2")
                return [
                    payments("CONFLICTING_PAYMENT_ID", row),
                    payments("CONFLICTING_PAYMENT_ID", other),
                ]
            case 7:
                return [
                    payments(
                        "INVALID_REFUND_REFERENCE", row._replace(event_type="refund", fee_cents=0)
                    )
                ]
            case 8:
                return [payments("INVALID_SCHEMA", row._replace(event_type="unknown"))]
            case _:
                event_id = f"EVT-SET-{key}-BAD"
                truncated = (event_id, f"SET-{key}-BAD")
                return [
                    InvalidDelivery(
                        arrival, "settlements", event_id, "INVALID_SCHEMA", (truncated,)
                    )
                ]
