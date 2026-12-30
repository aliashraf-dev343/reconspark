# ADR-010: Reconciliation joins and financial checks

Status: accepted

## Problem

One order can have several payments, and one payment can have several settlements and refunds.
Joining these records directly repeats amounts. An order of $300 with two payments and two
settlements would appear four times.

## Alternatives

1. Join all three sources and remove repeated rows afterwards.
2. Join the sources and correct amounts with window functions.
3. Reduce each side to one row per join key, then join.

## Decision

- Payments are summed per order and settlements per payment before each join. Refunds are summed per
  capture. Every join therefore keeps the number of rows on its left side.
- The two reconciliations are separate datasets, because an order variance and a settlement variance
  can describe the same transaction.
- Orphans are found with anti joins and stored separately.
- Before publication, counts and amounts are compared between Silver and Gold. For example, the
  settled amount in Silver must equal the settled amount of known payments plus orphan settlements.

## Reason

Aggregating first makes multiplication impossible instead of repairing it. The comparison detects
errors that unit tests cannot foresee, such as a changed join type or an unexpected input.

## Tradeoffs and limitations

- Aggregation needs a shuffle by order and by payment.
- Collecting identifiers per order makes results traceable, but an order with an extreme number of
  payments would produce a very large row.
- Metrics are calculated from the stored results. This avoids repeating the joins at the cost of
  reading those files again.
- The checks prove that money is conserved, not that each status is correct. Statuses are covered by
  tests with independently calculated results.
