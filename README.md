# Banking lakehouse and customer history

[![Pipeline checks](https://github.com/thoratdataengineer-gif/azure-banking-data-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/azure-banking-data-lakehouse/actions/workflows/ci.yml) · [Dipak Thorat](https://www.linkedin.com/in/dipak-thorat-12aug91/)

**[Project flow and worked example](PROJECT_FLOW.md)** · See why B003 changes customer segment while the transaction amount stays fixed.

**Which customer segment applied when a late transaction occurred?**

The Azure design tracks immutable ADLS folders in an Azure SQL batch ledger. ADF orchestrates Databricks processing across Bronze, Silver and Gold. Databricks SQL exposes daily totals for reporting.

## Detailed workflow

Follow the numbered steps down each panel. Side branches show controls, exceptions and recovery. The architecture describes the intended deployment. Sample results use synthetic records.

### 1. Register and land the batch

[![Register and land the batch, steps 1 to 5](workflow-1.svg)](workflow-1.svg)

[Open full size](workflow-1.svg) · [Read the code](adf/PL_Main.json)

### 2. Validate and merge transactions

[![Validate and merge transactions, steps 6 to 10](workflow-2.svg)](workflow-2.svg)

[Open full size](workflow-2.svg) · [Read the code](notebooks/lake.py)

### 3. Apply late customer history

[![Apply late customer history, steps 11 to 15](workflow-3.svg)](workflow-3.svg)

[Open full size](workflow-3.svg) · [Read the code](sql/customer_history.sql)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## What the demo shows

**Trace customer CUST01.** A segment change arrives out of order. The [SCD Type 2 query](sql/customer_history.sql) uses `LEAD` to close each interval at the next effective date. A transaction on the boundary belongs to the new segment. The local report shows Standard on January 1, Plus on January 2 and Premium on January 3, 2025.

**Handle late data.** The second file contains an older transaction, `B009`, worth 875.50. File tracking admits the new key while the merge protects `B001` from an older version. The [report](src/history.py) masks customer IDs for display. Masking alone cannot prevent re-identification. The synthetic source and Silver rows retain their original keys.

SQLite demonstrates point-in-time reporting. The optional Delta path rebuilds the dimension from the complete change feed. The [streaming example](integration/stream.py) flags five-minute windows for review.

## What happens when transactions conflict?

An exact repeat is safe. Two valid records with the same key and change time but different amounts or attributes stop the batch with `DQ_CONFLICT`. SQLite rolls back the version ledger, audit, Silver rows and checkpoint together. Correct the source and replay the failed batch. The [regression suite](tests/test_batch_safety.py) covers historical conflicts, rollback and retry.

[Operations and source mapping](docs/operations.md) · [Spark transformations](notebooks/lake.py) · [Delta integration tests](integration/test_delta.py)

## Amount validation

Both implementations accept nonnegative decimal amounts with an optional leading plus sign, up to 16 integer digits excluding leading zeros and at most two fractional digits. Values such as `1e3`, `-0` and `1.000` go to quarantine.

## Input quality

In the local runner, a malformed timestamp counts toward the rejection limit. Only valid rows move a time-based checkpoint. File tracking preserves late arrivals. A structural CSV error stops the entire load. The [regression tests](tests/test_batch_safety.py) exercise these boundaries.

## Run locally

Use Python 3.10+ from the repository root. The scripts use the standard library and synthetic data.

~~~bash
python src/local_etl.py --batch full
python src/local_etl.py --batch incremental
python src/history.py
python -m unittest discover -s tests -v
python src/pipeline.py --environment test
python src/check_sql.py
~~~

The main script writes to `output/`. Use a fresh directory with `--output` for a clean run. Both batches must use the same directory. The scenario script runs in memory.

| Metric | Full load | Incremental load |
|---|---:|---:|
| Input rows | 12 | 8 |
| Valid before deduplication | 11 | 7 |
| Quarantined | 1 | 1 |
| Duplicates within batch | 1 | 2 |
| Cumulative Silver rows | 10 | 13 |
| Cumulative amount | 1317.25 | 2440.00 |

[Audit log](examples/audit.csv) · [Rejected rows](examples/rejects.csv) · [Silver records](examples/silver.csv) · [Gold totals](examples/gold.csv) · [Test results](examples/test-results.txt)

Amounts in the exported CSV files use integer cents. The table above shows decimal units.

## SQL validation

Run `python src/check_sql.py` to execute the [reports](sql/analytics.sql) and [quality checks](sql/quality_checks.sql) in SQLite. The check uses temporary tables and integer cents to compare daily totals and category breakdowns with the local warehouse. It needs no cloud account.

## Local performance

**Median 0.2262 s | 44,201 rows/s**

Run `python src/benchmark.py` to time five fresh in-memory SQLite loads of 10,000 unique keys with varying dates, entities and amounts. Timing includes CSV reading, validation, merge and reconciliation. It excludes data generation, schema creation and CSV export. [Raw timings and versions](examples/benchmark.txt) vary by machine. See the [100,000-row run](examples/scale.txt) for a larger sample. Azure throughput remains unmeasured.

## Azure reference architecture

| Component | Purpose |
|---|---|
| Azure Data Factory | Orchestration, dependencies and retries |
| ADLS Gen2 / ADF MI | Secure source access |
| ADLS Gen2 | Raw data, quarantine and audit |
| Azure Databricks, PySpark, Spark SQL, Delta Lake | Data validation, MERGE and Gold aggregation |
| Azure SQL Database | Persistent batch completion ledger |
| Databricks SQL Warehouse | Business-ready data for reporting |
| Git, GitHub, Jenkins and ARM | CI/CD |

[Databricks notebook](notebooks/etl.py) · [ADF pipeline](adf/PL_Main.json) · [Quality checks](sql/quality_checks.sql) · [Azure setup and recovery guide](docs/azure.md)

The cloud configuration has not been validated against live services. The CI workflow runs the local suite and a separate Spark and Delta job. Check the latest run for execution status.
