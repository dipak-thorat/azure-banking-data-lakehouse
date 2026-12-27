# Operating guide

## Source contract

| Source | Target | Validation |
|---|---|---|
| transaction_id | Silver business key | Required, trimmed |
| customer_id | Entity identifier | Required, trimmed |
| product_type | Reporting dimension | Savings, Credit Card, Insurance |
| business_date | DATE | ISO calendar date |
| amount | DECIMAL(18,2) or local integer cents | Nonnegative, at most two decimal places |
| last_modified | UTC change time | Local CSV precision is seconds. Never truncate a higher-precision feed without a source sequence. |

New or missing columns fail the batch. Get producer approval and update the schema, test data and mappings together. An existing SQLite warehouse reconstructs version history from Bronze on first open. A pre-existing Delta table can seed only its current versions. Backfill older history from trusted raw files before relying on historical checks.

## Monitoring and recovery

Choose dev, test or prod with `python src/pipeline.py --environment test`. These are local policy profiles. Each has a separate output directory. Inspect events.jsonl for elapsed time, retry count, reject fraction, checkpoint and SLA flags. Reject rates above the configured ceiling roll back the local batch. Retry locked databases with bounded exponential backoff. For a conflict, identify the ambiguous version in restricted Bronze, request a corrected file and replay. Never edit a successfully processed file.

ADF passes the rejection ceiling and SLA through PL_Main. In a sandbox use separate dev, test and prod parameter templates, storage, credentials and catalogs. Supply real settings outside Git. Configure ADF Monitor for failures and SLA breaches. Keep one active writer. ADF advances the checkpoint only after success. Bronze and quarantine may persist after failure. Delta writes across tables are separate transactions. Retry the same input before another batch starts.

### Banking history and streaming

Pass a complete CSV feed patterned on `data/customer_changes.csv` through the customer_path widget. The Delta dimension uses a stable surrogate per customer and effective date. An empty or partial feed is unsafe. Each interval includes its start and excludes the next start. Check one current row per customer, unmatched transactions and sums by customer. These are transaction totals. A true closing balance also requires opening balances and debit/credit semantics. Review `sql/access.sql` before applying the example grants.

The integration test generates duplicate synthetic JSON events. Bronze is the input folder. Silver merges immutable event IDs and Gold recalculates five-minute windows for review. A ten-minute watermark bounds streaming state. Events beyond it may be discarded. The review flag is a rule, not a fraud determination. In a sandbox, connect `event_hubs(spark, kafka_options)` using the Kafka connector, a secret-backed configuration and a new checkpoint. Pass the result to `monitor(events, root, once=False)`. Persist the raw input separately for replay. Use a dashboard over Gold filtered to review=true. No live alerts are sent.

## Reproduce the performance checks

Use `python src/benchmark.py --rows 100000 --repeats 1` or up to 1000000 rows with enough memory. Local numbers exclude source generation and export. For Spark use Python 3.11, Java 17 and `python -m pip install -r integration/requirements.txt`. Run `python -m unittest discover -s integration -v` then `python integration/benchmark.py --rows 100000`. The first run needs Maven access for Delta. Review the formatted plans and timing spread with adaptive execution off and on. The first timing warms the engine. Compare coalesced partitions and final aggregates before claiming a speedup.

## Azure evidence to collect

Attach a sanitized pipeline run ID and activity durations, notebook result, Gold reconciliation, failed-batch checkpoint and retry evidence, Spark UI stage metrics and target checks. Omit credentials and raw customer data. No cloud execution is claimed here.
