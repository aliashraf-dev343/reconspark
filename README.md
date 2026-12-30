# ReconSpark

ReconSpark is a financial reconciliation engine built on Apache Spark. It compares orders, payments
and bank settlements to identify discrepancies such as missing payments, duplicate charges and
incorrect settlements. All data is synthetic, and the project has not processed real transactions.

## Status

The project is under development. The full pipeline works from synthetic data generation to
reconciliation, with full and incremental runs, backfills and recovery from interrupted runs.
Performance experiments and the dashboard are not implemented yet.

## Business problem

An order system, a payment processor and a bank each keep their own records, and the records do not
always agree. For example, a $1,000 payment with a $30 fee should settle as $970. If the bank
receives $920, a $50 discrepancy has to be found and explained.

## Technology

| Technology | Use |
|---|---|
| Python 3.11 | Application code |
| PySpark 3.5.10 on Java 17 | Data processing |
| YAML | Configuration |
| Pytest, Ruff | Tests and linting |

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
   .venv\Scripts\python -m pip install -e ".[dev]"
   ```

4. Set `HADOOP_HOME` in each terminal that runs Spark:

   ```powershell
   $env:HADOOP_HOME = "$env:LOCALAPPDATA\hadoop-3.3.6"
   ```

Linux needs Java 17 and Python 3.11 but not the Hadoop files. Installation on Linux has not been
tested yet.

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
results only if every captured, refunded and settled cent in Silver appears in them. Use `--help` after a command to see all options.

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

## Documentation

- [Data model](docs/data_model.md)
- [Business rules](docs/business_rules.md)
- [Runbook](docs/runbook.md)
- [ADR-006: Local Spark runtime](docs/decisions/006-local-spark-runtime.md)
- [ADR-007: Integer cents and ANSI mode](docs/decisions/007-numeric-correctness.md)
- [ADR-008: Bronze batch commits](docs/decisions/008-bronze-batch-commits.md)
- [ADR-009: Silver classification and publication](docs/decisions/009-silver-classification.md)
- [ADR-010: Reconciliation joins and financial checks](docs/decisions/010-reconciliation-joins.md)
- [ADR-011: Incremental runs, backfills and locking](docs/decisions/011-incremental-runs.md)
