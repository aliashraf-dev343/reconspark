# ADR-002: Parquet and CSV

Status: accepted

## Problem

Each layer is read several times, often for a few columns only. The format must preserve types and
make these reads inexpensive.

## Alternatives

1. **CSV:** readable text that any system can produce. It has no types and must be parsed completely
   for every query.
2. **Parquet:** a compressed, columnar binary format with a schema and statistics.

## Decision

CSV is accepted at the boundary, where source systems deliver files. All layers are stored as
Parquet.

## Reason

- **Columnar storage and column pruning:** Spark reads only the columns that a query needs. Summing
  one column read 5.1 MB of Parquet instead of 174.3 MB of CSV.
- **Compression:** similar values are stored together. The payments used 31.4 MB instead of 172.9 MB.
- **Types:** amounts and timestamps are stored as such and are not parsed again.
- **Predicate pushdown:** Parquet stores the minimum and maximum of each row group, so groups that
  cannot match a filter can be skipped.

| 1.04 million payments | CSV | Parquet |
|---|---|---|
| Read all columns | 3.00 s | 0.47 s |
| Sum of one column | 0.84 s | 0.12 s |
| Sum of rare amounts (filter) | 0.89 s | 0.17 s |

## Tradeoffs and limitations

- Parquet files cannot be read or corrected in a text editor.
- Predicate pushdown did not reduce the data read in the benchmark, because rare amounts are spread
  over all row groups. It helps only if the data is sorted or clustered by the filtered column.
- Partitioning by date reduced the data read for one day from 5.9 MB to 0.5 MB, and the time from
  0.14 s to 0.10 s. Reading all dates became slower, with 0.18 s instead of 0.14 s. The layers are
  not partitioned, because the pipeline always reads complete datasets.
- The files were in the operating system's cache, so the times show processing cost more than disk
  speed.
