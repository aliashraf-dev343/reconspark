# ADR-003: Batch processing

Status: accepted

## Problem

Orders, payments and settlements arrive at different times, and settlements follow payments by days.
The engine must decide when a missing record is a discrepancy and how often results are produced.

## Alternatives

1. Scheduled batch runs over all known records.
2. Spark Structured Streaming with stateful joins between the three sources.

## Decision

The pipeline processes batches. Each run states its as-of time, and an incremental mode recalculates
only the results that can have changed.

## Reason

- The shortest settlement deadline is 48 hours, so results that are seconds old bring no benefit.
- A run with a fixed input and as-of time can be repeated and compared. This is important for
  investigations and makes backfills simple.
- A stream-to-stream join would have to keep payments in its state until their settlements arrive.
  Records that arrive after the watermark would be dropped, although they still represent money.
- Batch runs start, finish or fail as a unit, which makes monitoring and recovery simple.

## Tradeoffs and limitations

- Results are only as current as the last run.
- Each run reads the history again.
- Streaming would become necessary if results had to trigger an action within seconds or minutes,
  such as blocking a duplicate charge. A stream could then provide early warnings while the batch
  run remains the authoritative result.
- The project contains no streaming implementation, so the comparison is not based on measurements.
