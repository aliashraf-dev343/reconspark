# ADR-008: Bronze batch commits

Status: accepted

## Problem

A batch consists of three files. If ingestion stops halfway, readers must not see part of a batch.
Repeating a batch must not duplicate records, and stored batches must not change unnoticed.

## Alternatives

1. Append to one Parquet dataset per source and remove duplicates later.
2. Write each batch to its own directory and treat existing directories as complete.
3. Write each batch to its own directory and record completion in a manifest.
4. Use a transactional table format such as Delta Lake.

## Decision

Use one directory per dataset and batch, with a manifest as the commit marker:

1. Check each source file's header and encoding, and compute its hash and record count.
2. If a manifest exists, compare hashes. Equal contents are a no-op; different contents fail.
3. Write Parquet to a staging directory and compare the record count with the source.
4. Move the datasets into place, then write the manifest with an atomic file replacement.

Readers find batches through manifests and verify the hashes of the stored files before reading.

## Reason

Appending would duplicate records on every retry, and an existing directory does not prove that a
write finished. The manifest gives a single point at which a batch becomes visible, without adding a
dependency.

Source values are stored as text, because converting them during ingestion would lose the original
content of invalid values.

## Tradeoffs and limitations

- Data without a manifest is moved to `_uncommitted/` rather than deleted, because the manifest of a
  completed batch may have been lost. These directories must be cleaned up manually.
- Verification reads every stored file once more before Spark does.
- Concurrent runs are prevented by the lock described in ADR-011, but only for the commands of this
  application.
- Hashes detect accidental changes. They do not protect against someone who also edits the manifest.
- Source files must have one record per line. Line breaks inside quoted fields are not supported;
  such lines are kept as malformed records.
- A wrong header, invalid UTF-8 or a missing file rejects the whole batch, because its records could
  not be interpreted reliably.
