# ReconSpark

ReconSpark is a financial reconciliation engine built on Apache Spark. It compares orders, payments
and bank settlements to identify discrepancies such as missing payments, duplicate charges and
incorrect settlements. All data is synthetic, and the project has not processed real transactions.

![Dashboard overview with synthetic data](docs/images/dashboard-overview.png)

## Business problem

An order system, a payment processor and a bank each keep their own records, and the records do not
always agree. For example, a $1,000 payment with a $30 fee should settle as $970. If the bank
receives $920, a $50 discrepancy has to be found and explained.

## Solution

The pipeline keeps every received record, separates valid from invalid and repeated records, and
compares the three sources as of a chosen point in time. Results are published only if every cent
is accounted for.

```mermaid
flowchart LR
    L[CSV files] --> B[(Bronze<br/>records as received)]
    B --> S[(Silver<br/>typed and deduplicated)]
    B -.-> Q[(Quarantine and duplicates)]
    S --> G[(Gold<br/>reconciliation results)]
    G --> D[Dashboard]
```

- **Exact amounts:** money is stored as integer cents, and no amount is calculated in floating point.
- **Deadlines:** a missing record is a discrepancy only after its deadline; before that it is pending.
- **Repeatable runs:** ingesting a batch twice has no effect, and past results can be rebuilt.
- **Incremental runs:** only results that can have changed are recalculated. Tests compare them with
  full runs row by row.
- **Safe publication:** readers see either the previous complete run or the new one.

[Architecture](docs/architecture.md) describes the components and their guarantees.

## Example

These records are part of the test data in `tests/fixtures/`.

| Order | Expected | Captured | Settlement expected | Settlement received | Result |
|---|---|---|---|---|---|
| `ORD-001` | $500.00 | $500.00 | $485.20 | $485.20 | Order and settlement `MATCHED` |
| `ORD-002` | $200.00 | none | none | none | `MISSING_PAYMENT` of $200.00 |
| `ORD-003` | $400.00 | $350.00 | $340.00 | $340.00 | `PARTIAL_PAYMENT`, $50.00 short |
| `ORD-006` | $300.00 | 2 x $300.00 | 2 x $291.00 | 2 x $291.00 | `OVERPAYMENT`, suspected duplicate charge |
| `ORD-007` | $250.00 | $250.00 | $242.50 | none | `MISSING_SETTLEMENT` of $242.50 |
| `ORD-008` | $1,000.00 | $1,000.00 | $970.00 | $920.00 | `SETTLEMENT_MISMATCH`, $50.00 short |

The source files look like this:

```text
order_id,customer_id,order_ts,expected_amount_cents,currency
ORD-001,C001,2026-01-05T10:00:00Z,50000,USD

event_id,payment_id,order_id,provider,event_type,amount_cents,fee_cents,event_ts,original_payment_id,currency
EVT-P001,PAY-001,ORD-001,Stripe,capture,50000,1480,2026-01-05T10:01:00Z,,USD

event_id,settlement_id,payment_id,settled_amount_cents,settlement_ts,currency
EVT-S001,SET-001,PAY-001,48520,2026-01-06T10:00:00Z,USD
```

## Technology

| Technology | Use |
|---|---|
| Python 3.11 | Application code |
| PySpark 3.5.10 on Java 17 | Data processing |
| Parquet | Storage of all layers |
| YAML | Configuration |
| Streamlit | Dashboard |
| Pytest, Ruff | Tests and linting |
| Docker, GitHub Actions | Container image and continuous integration |

## Installation on Windows

1. Install Java 17 and Python 3.11, then open a new terminal:

   ```powershell
   winget install EclipseAdoptium.Temurin.17.JDK
   winget install Python.Python.3.11
   ```

2. Download the Hadoop native files that Spark needs to write local files. They are community
   builds, not official Apache releases. See
   [ADR-006](docs/decisions/006-local-spark-runtime.md).

   ```powershell
   $hadoop = "$env:LOCALAPPDATA\hadoop-3.3.6"
   $source = "https://raw.githubusercontent.com/cdarlint/winutils/4c12f4040b8bb5ccc4b83938ce520602aea6c884/hadoop-3.3.6/bin"
   New-Item -ItemType Directory -Force "$hadoop\bin" | Out-Null
   Invoke-WebRequest -UseBasicParsing "$source/winutils.exe" -OutFile "$hadoop\bin\winutils.exe"
   Invoke-WebRequest -UseBasicParsing "$source/hadoop.dll" -OutFile "$hadoop\bin\hadoop.dll"
   Get-FileHash "$hadoop\bin\*" -Algorithm SHA256
   ```

   Expected SHA-256 hashes:

   | File | SHA-256 |
   |---|---|
   | `hadoop.dll` | `d7ab36a68518748cef142be2da5069b4c763c2cd764c1d2e6ac48c7200405be3` |
   | `winutils.exe` | `496a591eb1e67df2a620f710d529ba6ddfe1c19149e6647cc4e320bb0efd8553` |

3. In the repository folder, create the environment:

   ```powershell
   py -3.11 -m venv .venv
   .venv\Scripts\python -m pip install -e ".[dev,dashboard]"
   ```

4. Set `HADOOP_HOME` in each terminal that runs Spark:

   ```powershell
   $env:HADOOP_HOME = "$env:LOCALAPPDATA\hadoop-3.3.6"
   ```

Linux needs Java 17 and Python 3.11 but not the Hadoop files. The `Makefile` contains the commands
for Linux and macOS, starting with `make setup`. The CI workflow installs the package and runs the
tests on Ubuntu. The `Makefile` itself and macOS have not been tested.

## Usage

Generate a synthetic dataset and run the full pipeline:

```powershell
.venv\Scripts\python -m reconspark generate --rows 1000 --seed 42
.venv\Scripts\python -m reconspark run --mode full --as-of 2026-01-11T00:00:00Z
```

`run` ingests new batches (Bronze), validates and deduplicates them (Silver) and reconciles them
(Gold). The stages are also available as separate commands: `ingest`, `silver` and `gold --as-of`.

After a first full run, only the results that can have changed need to be recalculated:

```powershell
.venv\Scripts\python -m reconspark run --mode incremental --as-of 2026-01-12T00:00:00Z
```

To rebuild the results of a past time from the batches known by then, without replacing the
published results:

```powershell
.venv\Scripts\python -m reconspark backfill --as-of <time> --input-cutoff <time>
```

| Path | Contents |
|---|---|
| `data/landing/<batch>/` | Source CSV files, as delivered by the source systems |
| `data/expected/` | Expected results for tests; the pipeline does not read them |
| `data/bronze/<dataset>/<batch>/` | Ingested records as Parquet |
| `data/bronze/_manifests/` | One manifest per completed batch |
| `data/silver/runs/<run>/` | Valid, duplicate and quarantined records of one run |
| `data/silver/CURRENT.json` | Pointer to the published run, with its record counts |
| `data/gold/runs/<run>/` | Reconciliation results, orphans and metrics of one run |
| `data/gold/CURRENT.json` | Pointer to the published run, with its as-of time and status counts |

`--rows` is the number of orders. By default, orders cover ten days from 2026-01-01 in two batches:
the first holds everything delivered before 2026-01-10, and the second holds the following day,
including late payments and settlements. The same options and configuration always produce identical
files. An existing dataset is never overwritten; use `--data-dir` to write another one.

Running `ingest` again changes nothing. If a batch identifier is reused with different contents, the
command fails with exit code 1. `silver` rebuilds the layer from all ingested batches and publishes it
only if every ingested record is accounted for as valid, duplicate or quarantined. `gold` publishes its
results only if every captured, refunded and settled cent in Silver appears in them. Use
`--help` after a command to see all options.

## Dashboard

```powershell
.venv\Scripts\python -m streamlit run dashboard/app.py
```

The dashboard shows the latest published Gold run at `http://localhost:8501`. It starts no Spark
session: figures and charts come from small metric tables, and record searches return at most 500
rows. Set `RECONSPARK_DATA_DIR` to use another data directory.

![Dashboard charts with synthetic data](docs/images/dashboard-trends.png)

## Benchmarks

All times are medians of three runs on one laptop (Intel Core i7-10610U, 4 cores, 16 GB memory,
Windows 10, Spark `local[4]` with 2 GB driver memory). They describe this machine and synthetic data
only. [Benchmarks](benchmarks/README.md) contains the method, all results and their limitations.

| Order reconciliation | pandas | PySpark |
|---|---|---|
| 1,000 orders | 0.016 s | 1.08 s |
| 100,000 orders | 0.28 s | 1.30 s |
| 1,000,000 orders | 3.04 s | 2.04 s |

Spark also needed 9.2 s to start. For a single run at these sizes, pandas is faster overall.

| 1.04 million payments | CSV | Parquet |
|---|---|---|
| Size | 172.9 MB | 31.4 MB |
| Read all columns | 3.00 s | 0.47 s |
| Sum of one column | 0.84 s | 0.12 s |

| Other experiments | Result |
|---|---|
| Join with the provider configuration | Broadcast 0.49 s, sort-merge 0.98 s |
| Join in which one key holds 80% of the rows | 4.37 s, or 3.55 s when Spark splits the large partition |
| Gold run on 100,000 orders after a new batch | Full 16.6 s, **incremental 25.3 s** |

The incremental run produced the same results as the full run but was slower at this size.
[ADR-011](docs/decisions/011-incremental-runs.md) explains why.

## Tests

```powershell
.venv\Scripts\python -m pytest
.venv\Scripts\python -m pytest tests/unit           # does not start Spark
.venv\Scripts\python -m pytest tests/end_to_end     # runs the commands in separate processes
.venv\Scripts\python -m pytest tests/recovery       # terminates a run and repeats it
.venv\Scripts\python -m ruff check .
.venv\Scripts\python -m ruff format --check .
```

## Configuration

| File | Contents |
|---|---|
| `configs/spark.yaml` | Cores, driver memory, shuffle partitions and Spark UI |
| `configs/generator.yaml` | Amount range and anomaly rates of the synthetic data |
| `configs/reconciliation_rules.yaml` | Currency, payment grace period and provider settlement deadlines |

Unknown keys and invalid values are rejected when the files are loaded.

## Limitations

- All data is synthetic. Anomaly rates and settlement deadlines are illustrative.
- Spark runs in local mode on one machine. Behavior on a cluster has not been tested.
- USD is the only supported currency.
- One writer at a time is supported, and storage must be a local disk.
- Every run stores a complete copy of its results, and old runs are deleted manually.
- Exposure is an unresolved difference and not a confirmed loss.
- The CI workflow builds the Docker image and runs the pipeline in it with 200 orders. The dashboard
  has not been tested in the container.

## Possible extensions

- A transactional table format for concurrent writers and row-level changes.
- An incremental Silver layer.
- Execution on a Spark cluster with shared storage.
- Several currencies with dated exchange rates.

## Documentation

- [Architecture](docs/architecture.md)
- [Data model](docs/data_model.md)
- [Business rules](docs/business_rules.md)
- [Runbook](docs/runbook.md)
- [Benchmarks](benchmarks/README.md)

| Decision record | Subject |
|---|---|
| [ADR-001](docs/decisions/001-pyspark-and-pandas.md) | PySpark and pandas |
| [ADR-002](docs/decisions/002-parquet-and-csv.md) | Parquet and CSV |
| [ADR-003](docs/decisions/003-batch-processing.md) | Batch processing |
| [ADR-004](docs/decisions/004-parquet-snapshots.md) | Local Parquet snapshots instead of Delta Lake |
| [ADR-005](docs/decisions/005-medallion-architecture.md) | Medallion architecture |
| [ADR-006](docs/decisions/006-local-spark-runtime.md) | Local Spark runtime |
| [ADR-007](docs/decisions/007-numeric-correctness.md) | Integer cents and ANSI mode |
| [ADR-008](docs/decisions/008-bronze-batch-commits.md) | Bronze batch commits |
| [ADR-009](docs/decisions/009-silver-classification.md) | Silver classification and publication |
| [ADR-010](docs/decisions/010-reconciliation-joins.md) | Reconciliation joins and financial checks |
| [ADR-011](docs/decisions/011-incremental-runs.md) | Incremental runs, backfills and locking |

## License

[MIT](LICENSE). The Hadoop files for Windows are downloaded separately and have their own license.
