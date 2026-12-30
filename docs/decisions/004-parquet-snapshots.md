# ADR-004: Local Parquet snapshots instead of Delta Lake

Status: accepted

## Problem

Readers must never see a partly written result, and a failed run must not damage the previous one.
Parquet files alone provide no transactions.

## Alternatives

1. Overwrite Parquet directories in place.
2. Write each run to a new directory and publish it through a pointer file.
3. Use a transactional table format, such as Delta Lake or Apache Iceberg.

## Decision

Silver and Gold use the second approach. A run writes to `runs/<run_id>/`, passes its checks, and is
then published by replacing `CURRENT.json`. Bronze uses one directory and one manifest per batch, as
described in [ADR-008](008-bronze-batch-commits.md).

## Reason

- Overwriting deletes the old files before the new ones are complete, so a failure loses both.
- Replacing one small file is atomic on a local file system.
- Each run remains available for audits and as the basis of incremental runs.
- No further dependency is needed, and the mechanism is small enough to be tested completely.

## Tradeoffs and limitations

- Every run stores a complete copy. Old runs must be deleted manually.
- Only one writer is supported, protected by a lock file.
- A row cannot be updated, and a change to a few rows rewrites the dataset.
- Silver and Gold are published separately, not in one transaction.
- Object stores such as Amazon S3 have different rename and locking behavior. The mechanism has been
  tested only on a local disk.
- Delta Lake would be appropriate with several concurrent writers, frequent row-level changes, shared
  storage or a need for time travel across many versions.
