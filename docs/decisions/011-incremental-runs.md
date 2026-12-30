# ADR-011: Incremental runs, backfills and locking

Status: accepted

## Problem

A new batch usually affects a small part of the history. Recalculating every result repeats work,
but skipping a result that should have changed would make the output wrong. Late records, expired
deadlines and records invalidated by a later delivery must all be recognized.

## Alternatives

1. Always run in full.
2. Recalculate the orders and payments named in new batches.
3. Compare the records known to the previous and the current run, and recalculate what depends on
   the differences.
4. Use a table format with change tracking and `MERGE`, such as Delta Lake.

## Decision

An incremental Gold run recalculates:

- orders for which an order or payment was added or removed, and orders that were pending;
- payment families for which a payment or settlement was added or removed, or that contained a
  pending payment. A family is a capture with all its refunds, because the refund checks need all of
  them;
- orphans that belong to these orders and payments.

All other results are taken from the previous run. Contracts and financial checks apply to the
combined result, and metrics are recalculated from it.

An incremental run is rejected if there is no previous run, if the reconciliation rules have changed
or if the as-of time is earlier than before.

The Silver layer is always rebuilt in full. One record can change the outcome of others through its
event, payment or original payment identifier, so finding all affected records would itself require
several joins over the history.

Backfills use only the batches ingested by an input cutoff. They create complete runs but do not
change `CURRENT.json`, so that past results are never shown as current ones.

A lock file in the data directory allows one writing command at a time.

## Reason

Alternative 2 is simpler but incorrect. If a new batch repeats an old event with different contents,
the old payment is quarantined, and its order changes although the new record is not valid.

Tests compare incremental with full runs row by row, including data whose identifiers collide
deliberately.

## Tradeoffs and limitations

- The history is still read, and every run writes a complete copy of the results. The mode saves
  joins and aggregations, not input and output.
- In the benchmark with 100,000 orders, the incremental run took 25.3 s and the full run 16.6 s,
  although only 11% of the orders were recalculated. Finding the affected results and combining them
  with the previous ones cost more than it saved. Larger volumes have not been measured, so a full
  run is the better default at this size.
- A changed calculation in the code is not detected. A full run is needed after such a change.
- The previous Silver run must be kept, because an incremental run compares with it.
- A lock left behind by a terminated run must be deleted manually. Removing it automatically could
  allow two runs at the same time.
- The lock protects against other commands of this application on a local disk. It is not suitable
  for network file systems and gives no guarantees across several machines.
- Replacing one file is atomic, but Silver and Gold are published separately. If a run stops between
  them, Gold still refers to its older Silver run, which remains available.
- A transactional table format would provide concurrent writers, row-level changes and cleanup of
  old versions.
