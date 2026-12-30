# ADR-001: PySpark and pandas

Status: accepted

## Problem

The engine joins, aggregates and deduplicates three sources. The tool must handle the current data
and allow growth beyond the memory of one process.

## Alternatives

1. **pandas:** simple and fast for data that fits into memory. It loads complete datasets and mostly
   uses one core.
2. **PySpark:** divides data into partitions and processes them in parallel. It can write
   intermediate data to disk when memory is short, and the same code can run on a cluster.

## Decision

Use PySpark for the pipeline. The dashboard uses pandas, because it reads only small, precomputed
tables.

## Reason

- Reconciliation consists of joins and aggregations by key, which Spark can divide between tasks.
- Memory use depends mainly on partition size and not on total size. In the benchmark, pandas needed
  105 MB for 1,000 orders and 857 MB for one million orders.
- Execution plans, shuffles and join strategies can be inspected and controlled.

## Tradeoffs and limitations

| Orders | pandas | PySpark, session already started |
|---|---|---|
| 1,000 | 0.016 s | 1.08 s |
| 100,000 | 0.28 s | 1.30 s |
| 1,000,000 | 3.04 s | 2.04 s |

- Starting Spark took a further 9.2 s. Planning, scheduling and moving data between tasks cost time
  that small datasets do not repay.
- **pandas is the better choice** for the data volumes in this repository if speed on one machine is
  the only criterion. Spark becomes useful when data approaches the available memory or must be
  processed on several machines.
- The memory of the Spark process was not measured. It is limited to 2 GB of heap by configuration.
- Cluster execution has not been tested. The benchmark shows parallelism on one machine only.
