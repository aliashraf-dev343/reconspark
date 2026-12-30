# ADR-005: Medallion architecture

Status: accepted

## Problem

Source files contain errors and repeated deliveries, and rules change over time. A result must be
traceable to the received record, and it must be possible to calculate it again.

## Alternatives

1. Clean and reconcile the source files in one step and store only the result.
2. Separate received, validated and reconciled data into layers.

## Decision

| Layer | Contents | Question it answers |
|---|---|---|
| Bronze | Records exactly as received, with batch, file and ingestion time | What did the source send? |
| Silver | Typed records, separated into valid, duplicate and quarantined | Which records can be used, and why not the others? |
| Gold | Reconciliation results, orphans and metrics | Do the sources agree? |

## Reason

- **Replayability:** Silver and Gold can be rebuilt from Bronze after a correction or rule change.
- **Data quality:** each received record has exactly one outcome in Silver, and this is checked before
  publication.
- **Auditability:** Gold rows contain the source batch and file, the rule version and the run.
- **Separation:** the dashboard reads only Gold and contains no reconciliation rules.

## Tradeoffs and limitations

- The same records are stored several times.
- A run performs more reads and writes than a single step would.
- Bronze keeps invalid records. A real system with personal data would need access control and
  deletion rules for this layer.
