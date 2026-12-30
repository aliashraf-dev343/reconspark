# ADR-007: Integer cents and ANSI mode

Status: accepted

## Problem

Reconciliation compares amounts for exact equality. Floating-point values cannot represent most
decimal fractions exactly. By default, Spark 3.5 also returns `NULL` for invalid casts and wraps
around on integer overflow, so an error could become a plausible but wrong total.

## Alternatives

1. `DOUBLE` amounts with a comparison tolerance.
2. `DECIMAL(p, s)` amounts.
3. `BIGINT` cents, with Spark's default error handling or with ANSI mode.

## Decision

Store money as `BIGINT` cents and enable `spark.sql.ansi.enabled`. The setting is fixed in code
because changing it could change results.

## Reason

Integer addition is exact, and the single supported currency has two decimal places. ANSI mode makes
overflow and invalid casts raise errors, so failures are visible.

## Tradeoffs and limitations

- With ANSI mode, one invalid value fails the whole query. Validation must use `try_cast`, or read
  values as text and check them before conversion.
- Currencies with a different number of decimal places would need an explicit scale per currency.
