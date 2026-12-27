# Banking Data Processing and Lakehouse Analytics

**Personal portfolio work sample by Dipak Thorat** | Azure Data Engineering

Every record is fictional. This is independent demonstration code, not a client repository or production system.

## Business requirement

Process savings account, credit card and insurance-related transactions from ADLS Gen2. ADF copies approved client files into our Bronze layer if needed, or reads our controlled raw path directly. ADF calls Databricks and tracks successful immutable batch folders in our own Azure SQL. Analytics queries Gold through Databricks SQL Warehouse.

## Architecture

~~~mermaid
flowchart LR
 A["Client ADLS Gen2"] --> B["ADF approved copy"]
 B --> C["Own Bronze raw files"]
 D["Own controlled raw path"] -->|"No copy"| E["Databricks PySpark"]
 C --> E
 E --> F["Silver Delta MERGE"]
 F --> G["Gold banking summaries"]
 G --> H["Databricks SQL Warehouse"]
 H --> I["Analytics / Power BI"]
 E --> Q["Quarantine + audit"]
 G --> J["Own Azure SQL batch ledger"]
 J --> B
~~~

| Component | Purpose |
|---|---|
| Azure Data Factory | Orchestration, dependencies and retries |
| ADLS Gen2 / ADF MI | Secure source access |
| ADLS Gen2 | Raw data, quarantine and audit |
| Azure Databricks, PySpark, Spark SQL, Delta Lake | Data validation, MERGE and Gold aggregation |
| Azure SQL Database | Persistent batch completion ledger |
| Databricks SQL Warehouse | Business-ready data for reporting |
| Git, GitHub, Jenkins and ARM | CI/CD |

## Run locally (no cloud account needed)

Python 3.10+ is sufficient; no pip install required. Open a terminal in the repository:

~~~bash
python src/local_etl.py --batch full
python src/local_etl.py --batch incremental
python -m unittest discover -s tests -v
~~~

Python + SQLite models the ETL workflow locally, with money stored as integer cents. The Azure notebook uses PySpark, decimal money, Parquet and Delta Lake. The local test does **not** deploy Azure or test the cloud network.

| Metric | Full | Incremental |
|---|---:|---:|
| Input rows | 6 | 5 |
| Valid before deduplication | 5 | 4 |
| Rejected | 1 | 1 |
| Duplicate records | 1 | 1 |
| Silver cumulative rows | 4 | 6 |
| Silver / Gold cumulative amount | 415.75 | 530.75 |

Inspect output/gold.csv, output/silver.csv, output/rejects.csv and output/audit.csv.
The examples folder contains output generated from the local demo. Re-running the same file skips it. Remove generated output/ to start again. Tests use temporary databases and check full/incremental load, replay, failure rollback, schema mismatch and changed file.

## Sample columns

| Column | Meaning |
|---|---|
| transaction_id | Unique business key |
| customer_id | Related store, account or customer |
| product_type | Reporting category (Savings, Credit Card, Insurance) |
| business_date | Date of activity |
| amount | Non-negative synthetic money; includes intentional invalid data |
| last_modified | UTC source change timestamp |

## Azure workflow

1. Create two immutable input folders full/ and incremental/. Upload respective sample CSV files. For client storage use an approved input container; for own storage use bronze/full/ and bronze/incremental/.
2. Grant ADF MI Storage Blob Data Reader on approved client container and Storage Blob Data Contributor on own container. For cross-tenant clients use approved alternative identity arrangement; shipped ARM assumes same tenant. Configure private connectivity.
3. Run sql/control.sql on own Azure SQL. The ledger tracks one immutable folder per batch_id; it can be extended to file URI + ETag. Completed batch is skipped.
4. Run PL_Main with batch_id=full, source_folder=full, client_copy=true for client case. Landing child pipeline copies CSV to own bronze/full/. For own ADLS use batch_id=full, source_folder=bronze/full, client_copy=false. No additional copy. Repeat with incremental.
5. Notebook reads selected raw CSV folder directly; validates schema, sends bad records to quarantine, merges latest transactions into Silver Delta, builds Gold daily banking totals and writes audit.
6. ADF marks the batch complete only on notebook success. On failure rerun same unchanged batch. Corrections arrive under a new batch ID with newer last_modified, not by altering completed folders.
7. Analytics group receives USE CATALOG, USE SCHEMA and SELECT on Gold only. Power BI Databricks connector takes SQL Warehouse server hostname and HTTP path. Use sql/analytics.sql.

## Azure setup and deployment

- Provision a sandbox resource group, hierarchical namespace ADLS Gen2, Azure SQL control DB, Databricks UC-enabled workspace and compute. ARM deploys ADF and its orchestration assets, not these paid services. Stop compute when unused.
- Deploy ARM once to create the factory system-assigned managed identity. Provision identity permissions: ADF MI must be registered in Databricks, allowed workspace access and CAN ATTACH TO compute and notebook execution, with required Azure workspace IAM access. Grant ADF MI appropriate storage permissions. Validate ADF linked services in Studio.
- Configure a UC catalog/schema from parameters, Access Connector managed identity, storage credential and external location covering lake_root. Grant the job identity USE CATALOG/SCHEMA, CREATE TABLE, MODIFY and READ FILES/WRITE FILES in sandbox. Secure storage and network using approved private connectivity and ACL/RBAC. No keys in code.
- Create an Entra user for ADF MI in own Azure SQL control. Grant SELECT on control tables and EXECUTE on included procedures. Use SSMS or Azure SQL Query Editor as admin for setup. Do not grant write access on client source.
- Use Azure CLI and current Databricks CLI. Copy deployment/parameters.example.json to deployment/parameters.dev.json (ignored by Git). Replace all REPLACE values and environment settings. Use a unique factory name. Import notebooks/etl.py using workspace UI (path must match notebookPath), or use:

~~~bash
databricks workspace import-dir notebooks /Shared/azure-banking-data-lakehouse --overwrite
az login
az account set --subscription YOUR_SUBSCRIPTION
az deployment group validate --resource-group YOUR_RG --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
az deployment group create --resource-group YOUR_RG --mode Incremental --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
~~~

ADF Studio > Author > PL_Main > Debug or Add trigger > Trigger now. For scheduled deployment, create a Schedule Trigger only after verifying the manual execution. The included pipeline limits concurrency to one.

## Where we write each query

| Location | Code |
|---|---|
| Source owner's SSMS or Teradata SQL client | sql/source_full.sql and source_incremental.sql (database projects only) |
| Own Azure SQL | sql/control.sql |
| ADF Studio | ADF assets via ARM; adf/PL_Main.json is readable extract |
| Databricks | notebooks/etl.py |
| Databricks SQL | sql/quality_checks.sql and sql/analytics.sql |
| Synapse SQL editor | sql/synapse.sql (finance only) |
| Local terminal / Jenkins | src/local_etl.py, tests/test_etl.py, Jenkinsfile |
| Azure CLI / Jenkins | deployment/arm-template.json and deploy.sh |

## Error handling and optimization

| Issue | Where to check | Resolution |
|---|---|---|
| Source connection or permission | ADF Monitor, SHIR logs or JDBC exception | Check private route, valid TLS trust, read-only grants and secrets |
| Missing files or schema | ADF Copy, Databricks run output | Check input path/header, correct source issue |
| Duplicate key | Silver validation | Select newest timestamp, deterministic hash tie-break, MERGE |
| Bad amount or null | Quarantine and audit | Correct through source owner, process approved correction batch |
| Warehouse publication failed | Synapse procedure/ADF Monitor | Check permissions or schema; checkpoint unchanged, retry |
| Checkpoint conflict | SQL procedure error | Avoid overlap, investigate, retry from last successful watermark |
| Slow transformation | Spark UI, SQL history, ADF metrics | Push watermark filters, select needed columns, tune file size and partitioning |

Gold rebuild and full snapshot publication suit the tiny demo. At scale rebuild only affected partitions;
evaluate Delta OPTIMIZE/clustering and JDBC partitioning based on Spark UI and source load.
Timestamp windows assume complete source batches with increasing UTC timestamps. For late/same-timestamp
changes use an agreed overlap + MERGE, composite cursor or CDC/change tracking. Deletes need explicit
tombstones or reconciliation. Agree quarantine thresholds with the business.
Delta and Azure SQL writes are not a distributed transaction; replay with the same immutable input is
idempotent for MERGE and Gold rebuild. Avoid concurrent writers.

## CI/CD with Git, GitHub, Jenkins and ARM

1. Create a Jenkins multibranch pipeline for this repository. Agent requires Python 3, Azure CLI and current Databricks CLI.
2. PR/code review: Jenkins checks out code, runs tested local unit suite and syntax check. Merge reviewed change to main.
3. In Jenkins credentials set azure-deploy-sp (username=client ID, password=secret), azure-tenant, azure-subscription, azure-resource-group and portfolio-arm-parameters (secret file: filled parameter JSON). Service principal needs scoped ARM deployment and Databricks workspace permissions. Use workload identity federation when supported.
4. Run main branch with DEPLOY_AZURE=true only for a prepared sandbox. deployment/deploy.sh imports notebook, validates and deploys ARM in Incremental mode.
5. Test linked services, full/incremental, then verify counts. Promote the reviewed commit using separate DEV/TEST/PROD parameters and credentials with release approval. No automatic production deploy. For rollback redeploy previously approved code; assess Delta/SQL recovery and watermark separately. Never blindly reset checkpoints.

## Interview summary

Process savings account, credit card and insurance-related transactions from ADLS Gen2. ADF copies approved client files into our Bronze layer if needed, or reads our controlled raw path directly. ADF calls Databricks and tracks successful immutable batch folders in our own Azure SQL. Analytics queries Gold through Databricks SQL Warehouse.

## Validation status

Offline tests run against fictional data. Azure assets are reference implementations requiring a configured environment;
they have not been executed against real Azure, Teradata, SQL Server or Synapse here. Validate in a sandbox first.
