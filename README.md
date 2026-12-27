# Banking lakehouse and customer history

[![Pipeline checks](https://github.com/thoratdataengineer-gif/azure-banking-data-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/azure-banking-data-lakehouse/actions/workflows/ci.yml) · [Dipak Thorat](https://www.linkedin.com/in/dipak-thorat-12aug91/)

**[Project flow and worked example](PROJECT_FLOW.md)** · See why B003 changes customer segment while the transaction amount stays fixed.

**Which customer segment applied when a late transaction occurred?**

The Azure design tracks immutable ADLS folders in an Azure SQL batch ledger. ADF orchestrates Databricks processing across Bronze, Silver and Gold. Databricks SQL exposes daily totals for reporting.

<!-- controls -->
**26 local tests passed** · [Failure and recovery example](PROJECT_FLOW.md#release-controls) · [Test code](tests/test_controls.py)

How do you repair a late segment change safely? The SQLite example commits the corrected interval and a repair request together. A simulated crash leaves B003 in the old published snapshot. The retry rebuilds only the changed customer’s transactions, moves B003 from Standard to Plus and removes the request in the same transaction. A second retry has no work. The total remains 13 distinct transactions.

<!-- end controls -->

## Detailed workflow

[![Azure Banking Data Lakehouse flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [adf/PL_Main.json](adf/PL_Main.json) · [notebooks/lake.py](notebooks/lake.py) · [sql/customer_history.sql](sql/customer_history.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

[Storage and consumers](PROJECT_FLOW.md#storage-and-consumers)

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

### Check the Gold report

Run this command from the repository root. It loads the synthetic files into a fresh SQLite database, prints Gold and tests the [walkthrough queries](PROJECT_FLOW.md). It does not change saved data.

```bash
python -u tests/test_workflow_output.py
```

**Observed output**

```text
business_date | category | record_count | total_cents
2024-12-30 | Insurance | 1 | 87550
2025-01-01 | Credit Card | 1 | 4050
2025-01-01 | Savings | 1 | 12500
2025-01-02 | Insurance | 1 | 7525
2025-01-02 | Savings | 7 | 123375
2025-01-03 | Credit Card | 1 | 3000
2025-01-03 | Insurance | 1 | 6000
.
----------------------------------------------------------------------
Ran 1 test in 0.005s

OK
```

<details>
<summary>Read the SQL and its result</summary>

```sql
SELECT * FROM gold ORDER BY business_date, category;
```

```text
business_date | category | record_count | total_cents
2024-12-30 | Insurance | 1 | 87550
2025-01-01 | Credit Card | 1 | 4050
2025-01-01 | Savings | 1 | 12500
2025-01-02 | Insurance | 1 | 7525
2025-01-02 | Savings | 7 | 123375
2025-01-03 | Credit Card | 1 | 3000
2025-01-03 | Insurance | 1 | 6000
```

</details>

### Reproduce the local run

These results use a clean checkout and Python 3.12. Amounts in cents use two decimal places. Runtime varies. The JSON excerpts omit duration and timestamp. The cloud workflow above describes the deployment design.

Local command

```bash
python src/local_etl.py --batch full
```

**Observed output**

```text
{
  "batch": "full.csv",
  "status": "SUCCESS",
  "reject_rate": 0.08333333333333333,
  "raw": 12,
  "valid": 11,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 10,
  "silver_total_cents": 131725,
  "watermark": "1900-01-01T00:00:00",
  "sla_breached": false
}
```

Local command

```bash
python src/local_etl.py --batch incremental
```

**Observed output**

```text
{
  "batch": "incremental.csv",
  "status": "SUCCESS",
  "reject_rate": 0.125,
  "raw": 8,
  "valid": 7,
  "rejected": 1,
  "duplicates": 2,
  "silver_count": 13,
  "silver_total_cents": 244000,
  "watermark": "1900-01-01T00:00:00",
  "sla_breached": false
}
```

Rebuild the customer intervals in memory

```bash
python src/history.py
```

**Observed output**

```text
B009 ****01 2024-12-30 Standard 87550
B001 ****01 2025-01-01 Standard 12500
B002 ****02 2025-01-01 Standard 4050
B003 ****01 2025-01-02 Plus 7525
B004 ****03 2025-01-02 Premium 20000
B010 ****00 2025-01-02 Standard 25250
B011 ****01 2025-01-02 Plus 13225
B012 ****02 2025-01-02 Standard 14425
B013 ****03 2025-01-02 Premium 15625
B014 ****04 2025-01-02 Plus 16825
B015 ****00 2025-01-02 Standard 18025
B006 ****02 2025-01-03 Standard 3000
B007 ****01 2025-01-03 Premium 6000
```

Run the local suite, including the workflow output check

```bash
python -m unittest discover -s tests -v
```

**Observed output summary**

```text
Ran 26 tests in 0.475s

OK
```

Local command

```bash
python src/pipeline.py --environment test
```

**Observed output**

```text
{
  "batch": "full.csv",
  "status": "SUCCESS",
  "reject_rate": 0.08333333333333333,
  "raw": 12,
  "valid": 11,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 10,
  "silver_total_cents": 131725,
  "watermark": "1900-01-01T00:00:00",
  "sla_breached": false,
  "attempt": 1
}
{
  "batch": "incremental.csv",
  "status": "SUCCESS",
  "reject_rate": 0.125,
  "raw": 8,
  "valid": 7,
  "rejected": 1,
  "duplicates": 2,
  "silver_count": 13,
  "silver_total_cents": 244000,
  "watermark": "1900-01-01T00:00:00",
  "sla_breached": false,
  "attempt": 1
}
```

Local command

```bash
python src/check_sql.py
```

**Observed output**

```text
SQL checks passed for 7 daily groups and 3 categories
```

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
