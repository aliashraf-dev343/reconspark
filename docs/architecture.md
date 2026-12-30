# Architecture

## Overview

```mermaid
flowchart LR
    G[Synthetic data generator] --> L[Landing CSV files]
    L --> B[(Bronze<br/>records as received)]
    B --> S[(Silver<br/>typed and deduplicated)]
    B -.-> Q[(Quarantine and duplicates)]
    S --> R[Order and settlement<br/>reconciliation]
    C[Reconciliation rules] --> S
    C --> R
    R --> V{Contracts and<br/>financial checks}
    V -->|passed| P[(Gold)]
    V -->|failed| X[Run is not published]
    P --> D[Dashboard]
```

| Component | Location | Responsibility |
|---|---|---|
| Command-line interface | `src/reconspark/cli.py` | Commands, exit codes, lock |
| Generator | `src/reconspark/generators/` | Synthetic source files and independently calculated expected results |
| Ingestion | `src/reconspark/ingestion/` | Source files to Bronze, one manifest per batch |
| Transformations | `src/reconspark/transformations/` | Validation, deduplication and quarantine |
| Reconciliation | `src/reconspark/reconciliation/` | Statuses, orphans, metrics and the selection of affected results |
| Validation | `src/reconspark/validation/` | Data contracts and conservation of money |
| Storage | `src/reconspark/storage/` | Publication of runs and locking |
| Pipelines | `src/reconspark/pipelines/` | Construction of the Silver and Gold layers |
| Dashboard | `dashboard/` | Read-only view of the published Gold run |

## A full run

1. `run` takes the lock of the data directory and starts Spark.
2. New batches in `landing/` are ingested. Completed batches are recognized by their manifests and
   skipped.
3. Silver is rebuilt from all batches in a new run directory and published if every record has
   exactly one outcome.
4. Gold is calculated from the published Silver run in another new directory. It is published if the
   contracts hold and no captured, refunded or settled cent is missing.
5. The run ends with exit code 0. After any failure, the previously published runs remain current.

An incremental run differs only in step 4: it recalculates affected results and copies the others
from the previous run. See [ADR-011](decisions/011-incremental-runs.md).

## Execution in Spark

The command starts one Java process that contains the driver and, in local mode, also the executor.
`local[4]` provides four task slots, so at most four partitions are processed at the same time.

| Operation | Type | Effect |
|---|---|---|
| Typing, validation rules, status calculation | Narrow | Runs within a partition, without a shuffle |
| Deduplication by event key | Wide | Shuffles records by event identifier |
| Payments per order, settlements per payment | Wide | Shuffles by order or payment before the join |
| Joins of reconciled totals | Wide or broadcast | Spark selects a broadcast join if one side is small enough |
| Provider deadlines | Broadcast | The configuration has one row per provider |

Transformations only describe the work. Each write starts at least one job. Reconciliation results
are written first, and metrics are derived from the stored files, so that the joins are not repeated.

Local mode runs tasks in parallel on one machine. It shows how Spark divides work but provides no
fault tolerance across machines, and its shuffles do not use a network.

## Guarantees

| Guarantee | Mechanism | Test |
|---|---|---|
| Repeated ingestion has no effect | Manifest with file hashes | `tests/integration/test_bronze.py` |
| No received record is lost | Outcome counts compared with Bronze | `tests/integration/test_silver_pipeline.py` |
| No amount is lost or multiplied | Aggregation before joins and conservation checks | `tests/integration/test_gold_pipeline.py` |
| Incremental and full runs agree | Comparison of all rows | `tests/integration/test_incremental.py` |
| An interrupted run is never visible | Pointer file, replaced last | `tests/recovery/test_interrupted_run.py` |

The limits of these guarantees are described in the decision records.
