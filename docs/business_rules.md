# Business rules

This document defines the rules that the reconciliation engine implements. Configurable values
are in `configs/reconciliation_rules.yaml`. Expected results for each rule are in
`tests/fixtures/expected/`.

## As-of time

Results describe one point in time. Orders, payment events and settlements that occurred after the
as-of time are left out, and their number is reported. All other ingested records are used, even if
they arrived after the as-of time.

A backfill also has an input cutoff, which leaves out batches ingested later. The as-of time selects
what had happened, and the input cutoff selects what was known. Both are needed to reproduce the
results of a past day.

## Order-to-payment reconciliation

```text
payment variance = expected order amount - gross captured amount
payment deadline = order time + payment grace period
```

| Condition | Status |
|---|---|
| Variance is zero | `MATCHED` |
| Variance is negative | `OVERPAYMENT`, without waiting for the deadline |
| Variance is positive, deadline not passed | `PENDING_PAYMENT` |
| Variance is positive, deadline passed, nothing captured | `MISSING_PAYMENT` |
| Variance is positive, deadline passed, something captured | `PARTIAL_PAYMENT` |
| Payment refers to an unknown order | `ORPHAN_PAYMENT` |

- A deadline has passed only when the as-of time is strictly later than the deadline.
- Refunds are reported separately and never reduce the captured amount, so a refunded order does
  not appear unpaid.
- Captures are summed per order before the join, which prevents row multiplication.
- `suspected_duplicate_charge` is set when an order is overpaid and has at least two distinct
  captures with the same provider and amount. The status remains `OVERPAYMENT`. The flag is an
  indication for investigation, not proof of a duplicate charge.

## Payment-to-settlement reconciliation

```text
signed amount       = amount for captures, -amount for refunds
expected settlement = signed amount - processing fee
settlement variance = expected settlement - actual settlement
settlement deadline = payment event time + provider settlement SLA
```

A variance with the same sign as the expected settlement means that the settlement is
**incomplete**. A variance with the opposite sign means that it is **excessive**. Comparing signs
is necessary because an unsettled refund has a negative variance, which would look like an excess
if only `actual > expected` were tested.

| Condition | Status |
|---|---|
| Variance is zero | `MATCHED` |
| Excessive | `SETTLEMENT_MISMATCH`, without waiting for the deadline |
| Incomplete, deadline not passed | `PENDING_SETTLEMENT` |
| Incomplete, deadline passed, no allocation received | `MISSING_SETTLEMENT` |
| Incomplete, deadline passed, some allocation received | `SETTLEMENT_MISMATCH` |
| Settlement refers to an unknown payment | `ORPHAN_SETTLEMENT` |

If the expected settlement is zero, any nonzero variance is treated as excessive.

## Refunds

- A refund must name an original capture. A blank or contradictory reference is quarantined.
- A refund whose capture has not arrived is kept, and `refund_capture_unresolved` is set until the
  capture arrives.
- When the refunds of a capture add up to more than the capture, they are kept and
  `refund_exceeds_capture` is set. Quarantining them would hide cash that actually moved.

## Duplicates and quarantine

- Identical records with the same event identifier are repeated deliveries. The first copy to be
  ingested is kept, and the others are stored separately as duplicates.
- Copies are compared by their original text. If any version differs, all versions are quarantined,
  including those that would be valid on their own.
- Distinct payments for the same order are never treated as duplicate deliveries.
- A quarantined record lists every reason that applies. A line with the wrong number of columns is
  reported only as `INVALID_SCHEMA`, because its values cannot be assigned to columns reliably.

| Reason code | Condition |
|---|---|
| `INVALID_SCHEMA` | Wrong number of columns, missing required value or unknown event type |
| `MISSING_ORDER_ID` | Payment or order without an order identifier |
| `INVALID_AMOUNT` | Not an integer, or negative where a nonnegative amount is required |
| `INVALID_CURRENCY` | Not the configured currency |
| `INVALID_TIMESTAMP` | Not a valid ISO 8601 date and time with a UTC offset, such as `2026-01-05T10:00:00Z` |
| `UNKNOWN_PROVIDER` | Provider is not configured, so no settlement deadline is known |
| `CONFLICTING_EVENT_ID` | One event identifier with different contents; all versions are quarantined |
| `CONFLICTING_PAYMENT_ID` | One payment identifier under different, otherwise valid events; all are quarantined |
| `INVALID_REFUND_REFERENCE` | Refund without an original payment, refund of another refund or of another order's payment, or capture that names an original payment |

A missing parent record is not a quarantine reason, because the parent may arrive later. After a
provider is added to the configuration, rebuilding the Silver layer accepts its payments.

A settlement identifier may appear in several events, because one settlement can have several
allocations. The same allocation sent again under a new event identifier can therefore not be
recognized as a duplicate.

## Metrics

- **Pending** items are not due yet. **Discrepant** items are all others that are not `MATCHED`.
- **Reconciliation rate** = matched / (matched + discrepant). Pending items are left out, and the
  rate is empty when nothing is due. Orphan
  payments have no order, so they are counted separately and do not affect the order rate.
- Daily metrics use UTC dates: orders count on the order date, and payments with their settlements on
  the payment date. A late settlement therefore corrects the day of its payment. Orphan settlements
  count on the settlement date.
- `order_captured_amount_cents` covers payments of known orders by order date.
  `captured_amount_cents` covers all payments, including orphans, by payment date.
- Counts and amounts can be added up across days. Rates must be recalculated from the counts.

## Exposure

Exposure is the absolute variance of discrepant items. The absolute variance of pending items is
reported separately as a pending amount.

Signed variance and absolute exposure are reported separately. Order-level and settlement-level
exposure must not be added together, because both can describe the same transaction. An unresolved
discrepancy is not a confirmed financial loss.
