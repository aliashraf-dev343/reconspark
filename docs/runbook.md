# Runbook

Commands are run from the repository directory with `.venv\Scripts\python -m reconspark`. Every
command writes structured logs to stderr and returns 0 on success, 1 on failure and 2 for invalid
arguments.

## Regular operation

1. Place each delivery in `data/landing/<batch>/` as `orders.csv`, `payments.csv` and
   `settlements.csv`.
2. For the first run, or after a change of rules or code: `run --mode full --as-of <time>`.
3. Afterwards: `run --mode incremental --as-of <time>`.

A run without new batches is useful too, because it re-evaluates items whose deadline has passed.

## Failures

A failed or terminated run never changes published results. After the cause is resolved, the same
command can be repeated.

| Message | Meaning | Action |
|---|---|---|
| `Another run is using ...` | Another command is active, or a terminated run left its lock | Check whether the named process is running. If it is not, delete the named lock file |
| `Batch ... was already ingested with different contents` | A batch identifier was reused | Deliver the changed files under a new batch identifier |
| `header must be`, `not valid UTF-8`, `Cannot read source file` | The delivery is unusable | Correct the files; nothing was ingested |
| `modified after ingestion`, `differ from the manifest` | Bronze files were changed | Restore them from a backup, or move the batch and its manifest away and ingest it again |
| `An incremental run is not possible because ...` | Previous results cannot be reused | Use `--mode full` |
| `Rebuild the Silver layer first` | The rules changed after Silver was built | Use `run --mode full` |
| `is missing or incomplete` | A run directory was deleted | Use `--mode full` |
| `Reconciliation does not balance` | Money was lost or multiplied; a defect | Do not use the run. Compare the totals named in the message |
| `HADOOP_HOME is not set`, `Java was not found` | Incomplete installation | See the installation section of the README |

## Investigating quarantined records

Quarantined records are in `data/silver/runs/<run>/quarantine/`, with their reasons, original values,
batch and file. To accept corrected records, deliver them in a new batch **with a new event
identifier**. Repeating the identifier with different contents would be a conflict.

After a provider was added to the configuration, a full run accepts its earlier payments.

## Backfills

`backfill --as-of <time> --input-cutoff <time>` rebuilds results from the batches ingested by the
cutoff. The result is in `data/gold/runs/<run>/` and does not replace the published one. The run
identifier is in every log line.

## Disk space

Runs are never deleted automatically. While no command is active, a run directory can be deleted
unless one of these refers to it:

- `run_id` in `data/silver/CURRENT.json` or `data/gold/CURRENT.json`;
- `source_run_id` in `data/gold/CURRENT.json`, which the next incremental run needs.

`data/bronze/` must be kept, because all other data can be rebuilt from it.
