# Benchmarks

The scripts measure the engine on one machine. They need the `benchmark` dependencies:

```powershell
.venv\Scripts\python -m pip install -e ".[benchmark]"
```

## Preparation

```powershell
.venv\Scripts\python -m reconspark generate --rows 1000000 --batches 1 --data-dir data/source_1m
.venv\Scripts\python -m reconspark ingest --data-dir data/source_1m
.venv\Scripts\python -m reconspark silver --data-dir data/source_1m
.venv\Scripts\python benchmarks/prepare.py --source data/source_1m

.venv\Scripts\python -m reconspark generate --rows 100000 --data-dir data/source_100k
.venv\Scripts\python -m reconspark ingest --data-dir data/source_100k
```

## Execution

| Command | Experiment |
|---|---|
| `python benchmarks/benchmark_pandas.py` | pandas and PySpark on the same reconciliation |
| `python benchmarks/benchmark_storage.py` | CSV and Parquet; date partitioning |
| `python benchmarks/benchmark_joins.py` | Join strategies, Adaptive Query Execution, skew |
| `python benchmarks/benchmark_gold.py --input data/source_100k` | Full and incremental Gold runs |

Run one script at a time, with the computer connected to power and otherwise idle.

## Method

- Every variant of an experiment must produce the same result; otherwise the script stops.
- Each query runs once without being recorded, and then three times. The median is reported, and all
  measured times are stored.
- Spark's startup time is reported separately and is not part of the query times.
- Every query ends with an action. Rows are either aggregated or written to Spark's `noop` sink.
- Files are read from the operating system's cache after the first run, so the times mostly show
  processing cost and not disk speed.
- Results are written to `results/` with the hardware, software versions and Spark configuration.

## Environment

Intel Core i7-10610U (4 cores, 8 threads), 16 GB memory, SSD, Windows 10, Java 17.0.21, Python 3.11.9,
PySpark 3.5.10, pandas 2.3.3. Spark used `local[4]`, 2 GB of driver memory and 8 shuffle partitions.
Measured on 2026-12-30. The complete values are in [`results/`](results/).

## Results

### pandas and PySpark

Both read Parquet files, reconcile orders with payments and return the number of orders and the
exposure for each status.

| Orders | pandas | pandas peak memory | PySpark | PySpark, first run |
|---|---|---|---|---|
| 1,000 | 0.016 s | 105 MB | 1.08 s | 4.09 s |
| 100,000 | 0.28 s | 260 MB | 1.30 s | 1.66 s |
| 1,000,000 | 3.04 s | 857 MB | 2.04 s | 2.44 s |

Starting Spark took 9.2 s in addition. A thousand times more orders took pandas about 190 times as
long and Spark about twice as long, because most of Spark's time on small data is overhead.

### CSV and Parquet

1,040,546 payments; 172.9 MB as CSV and 31.4 MB as Parquet.

| Query | CSV | Parquet | CSV read | Parquet read |
|---|---|---|---|---|
| All columns | 3.00 s | 0.47 s | 174.3 MB | 31.6 MB |
| Sum of one column | 0.84 s | 0.12 s | 174.3 MB | 5.1 MB |
| Filter on rare amounts | 0.89 s | 0.17 s | 174.3 MB | 5.1 MB |

The filter did not reduce the Parquet data read, because rare amounts occur in every row group.

### Partitioning by date

| Query | Unpartitioned | Partitioned | Unpartitioned read | Partitioned read |
|---|---|---|---|---|
| All dates | 0.14 s | 0.18 s | 5.1 MB | 5.4 MB |
| One date | 0.14 s | 0.10 s | 5.9 MB | 0.5 MB |
| Three dates | 0.19 s | 0.10 s | 5.9 MB | 1.6 MB |

Spark skips the directories of other dates. At this size the time saved is small.

### Broadcast and sort-merge joins

1,040,546 payments joined with three provider rows.

| Strategy | Time | Shuffled data | Operator in the plan |
|---|---|---|---|
| Broadcast | 0.49 s | none | `BroadcastHashJoin` |
| Sort-merge | 0.98 s | 5.9 MB | `SortMergeJoin` |

A broadcast sends the small side to every task, so the payments do not have to be moved or sorted.

### Adaptive Query Execution

Reconciliation of one million orders.

| Shuffle partitions | AQE | Time | Tasks |
|---|---|---|---|
| 8 | on | 3.36 s | 13 |
| 8 | off | 2.01 s | 17 |
| 200 | on | 2.45 s | 13 |
| 200 | off | 4.12 s | 209 |

AQE combined small shuffle partitions, which reduced 209 tasks to 13. Its effect on the time is
**not conclusive**: in an earlier run of the same benchmark, during which other programs were active,
the variants with 200 partitions had the opposite order. The join strategy was the same in all cases.

### Skewed keys

4,000,000 generated rows joined with 100,000 keys, without broadcast. In the skewed variant, one key
holds 80% of the rows.

| Keys | Skew handling | Time | Median task reads | Largest task reads |
|---|---|---|---|---|
| Uniform | off | 3.71 s | 33.8 MB | 34.3 MB |
| Uniform | on | 3.78 s | 33.8 MB | 34.3 MB |
| Skewed | off | 4.37 s | 13.7 MB | 213.2 MB |
| Skewed | on | 3.55 s | 53.4 MB | 53.4 MB |

Without handling, one task read most of the data and took 2.35 s, while the median task took 0.27 s.
With handling, Spark split the large partition. The thresholds were lowered to 16 MB, because the
defaults apply to much larger partitions. A few popular payment providers would not cause this effect
in joins by order, because the rows of one provider belong to many different orders.

### Full and incremental Gold runs

99,496 orders and 103,916 payments, after a second batch was added.

| Mode | Time | Orders recalculated |
|---|---|---|
| Full | 16.6 s | 99,496 |
| Incremental | 25.3 s | 10,863 |

The results were identical. The incremental run was slower, because it also reads the previous
records and results, compares them and writes a complete copy.

## Limitations

- One laptop with other programs open. Small differences are not meaningful.
- Three repetitions show the spread but do not support statistical conclusions.
- Local mode has no network traffic between machines, so shuffles are cheaper than on a cluster.
- The memory of the Spark process was not measured.
