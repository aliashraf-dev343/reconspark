# ADR-009: Silver classification and publication

Status: accepted

## Problem

Validation must not lose records, and a failed run must not damage the last good result. A new
record can also change the outcome of an earlier one, for example when a second version of an event
arrives with a different amount.

## Alternatives

1. Filter out invalid records and call `dropDuplicates` on the event identifier.
2. Assign one outcome to every record, then write each outcome to its own dataset.
3. Overwrite the Silver directories in place, or write each run to a new directory.

## Decision

- Every Bronze record is classified as valid, duplicate or quarantined.
- The layer is rebuilt from all ingested batches.
- Each run writes to `runs/<run>/`. After the checks pass, `CURRENT.json` is replaced atomically.
- Quarantined and duplicate records are stored inside the run, so that they always belong to the
  same input as the valid records.

## Reason

`dropDuplicates` would keep an arbitrary version of a conflicting event without reporting it. With
one outcome per record, the three counts must add up to the record counts in the Bronze manifests,
which detects lost and multiplied records.

Window functions compare all versions of an event and choose the copy to keep in one shuffle.
Aggregating and joining back would need more steps for the same result.

Overwriting in place would expose readers to a partial result, and a failure would leave none.

## Tradeoffs and limitations

- Every run processes the full history, also in incremental mode. See ADR-011.
- Old and failed runs are not deleted, so they accumulate until they are removed manually.
- The classified records are cached while three outputs are written. If memory is insufficient,
  Spark writes the cache to disk.
- All copies of one event are processed by one task. Events with extremely many copies would cause
  data skew.
