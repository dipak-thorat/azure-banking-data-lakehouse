# Banking lakehouse | Which segment owned a transaction on January 2?

[Overview](README.md) · [Batch orchestration](adf/PL_Main.json) · [Delta implementation](notebooks/lake.py) · [History views](sql/customer_history.sql)

**Scenario.** A customer upgrades twice. The second upgrade reaches the bank first. A report that joins every payment to the current customer segment would move older transactions into the wrong segment.

**Expected result.** Transaction B003 keeps its amount of **75.25** and moves from Standard to Plus once the missing effective date arrives. The following design uses the synthetic customer and transaction files.

## 1. Follow the batch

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

<details>
<summary>Read all 15 steps as text</summary>

1. **Identify the input** — Supply an immutable batch ID, source folder and lake root. *Input* — The example uses full and incremental batches. Never reuse an ID for changed files.
2. **Already complete?** — CheckBatch reads the Azure SQL file batch register. *Yes • skip* — Leave the published data unchanged. Only unprocessed batches enter Land.
3. **Choose the landing route** — The Land pipeline evaluates the client_copy parameter. *Copy enabled* — Copy approved client files to the Bronze folder named by batch ID.
4. **Resolve the CSV path** — Use the copied batch folder or the controlled source folder. *Copy disabled* — Read already landed files directly from source_folder. Keep the original batch.
5. **Start Azure Databricks** — ADF passes the resolved path and optional customer history path. *Stop* — If landing or schema validation fails, leave the batch incomplete for retry.
6. **Validate Bronze rows** — Check transaction ID, customer, product, dates and decimal amount. *Quarantine* — B005 has a malformed amount. B008 has a negative value. Retain the rejected rows.
7. **Quality limits met?** — Reconcile raw rows with valid plus rejected rows and check the reject rate. *No • stop* — Investigate the run-specific quarantine and resolve the source issue.
8. **Compare version hashes** — Check each ID and timestamp against the event ledger. *Conflict* — Stop on different payloads at the same version. Ignore exact copies of B002.
9. **Merge Delta Silver** — Keep the latest version per ID and insert unseen late transactions. *Example* — B001 stays at 125.00 despite a stale value of 99.00. Late B009 adds 875.50.
10. **Rebuild daily Gold** — Group by business date and product. Compare counts and amounts to Silver. *Sample result* — 13 unique transactions total 2,440.00. A mismatch blocks batch completion.
11. **Customer feed supplied?** — With customer_path, read the complete effective-dated feed. *No • bypass* — Skip steps 12–14. Continue to audit and batch completion at step 15.
12. **Build SCD Type 2 intervals** — Order changes per customer. LEAD supplies the exclusive end date. *Example* — CUST01 moves from Standard to Plus on January 2 and Premium on January 3.
13. **Match by business date** — Join each transaction to the interval containing its business date. *Stop* — An empty or incomplete dimension or uncovered customer blocks publication.
14. **Merge dimension and facts** — Refresh fact keys from the full Silver snapshot after dimension changes. *Correction* — B003 moves to Plus. Its amount stays 75.25. Replay both writes if the fact merge fails.
15. **Audit and commit the batch** — Write run metrics. ADF calls CommitBatch only after notebook success. *Reporting* — Databricks SQL can serve the daily report. Check one current customer row and one fact per ID.

</details>

1. [ADF](adf/PL_Main.json) identifies the folder by `batch_id`. [The batch register](sql/control.sql) tracks completion. The optional client copy brings in external files. For already landed data, the project uses Bronze folders such as `full` and `incremental`.
2. [The notebook](notebooks/etl.py) validates amounts, dates and keys. Modification time determines the current transaction. A different payload with the same ID and timestamp requires investigation.
3. Supplying `customer_path` enables the history path shown above. Use the complete set of effective dates. Sort by `valid_from` for each customer. Each next start date closes the prior interval.
4. Re-evaluate facts against the complete Silver snapshot. The fact merge can delete target rows absent from its source. Passing only changed transactions here would remove unrelated facts.

## 2. Reconstruct the history

The [customer change file](data/customer_changes.csv) lists Premium before Plus. Effective order for CUST01 gives these intervals.

| Segment | Start included | End excluded | Example |
|---|---|---|---|
| Standard | 2024-01-01 | 2025-01-02 | B001 on January 1 |
| Plus | 2025-01-02 | 2025-01-03 | B003 on January 2 |
| Premium | 2025-01-03 | Open | B007 on January 3 |

Before Plus arrives, Standard extends to January 3. Inserting Plus shortens that interval. The exclusive end keeps B003 from matching two segments. The local fact key becomes `CUST01/2025-01-02`.

## 3. Read the join

This SQLite example follows [customer_history.sql](sql/customer_history.sql). The left join keeps unmatched transactions visible for investigation.

```sql
WITH history AS (
    SELECT customer_id, segment, valid_from,
           LEAD(valid_from) OVER (
               PARTITION BY customer_id ORDER BY valid_from
           ) AS valid_to
    FROM customer_changes
)
SELECT s.id, s.business_date, h.segment, s.amount_cents
FROM silver s
LEFT JOIN history h ON s.entity = h.customer_id
 AND s.business_date >= h.valid_from
 AND (h.valid_to IS NULL OR s.business_date < h.valid_to)
WHERE s.id = 'B003';
```

Expected row after the correction is `B003 | 2025-01-02 | Plus | 7525`. The following check against the local views should return zero rows.

```sql
SELECT s.id, COUNT(d.customer_sk) AS matches
FROM silver s
LEFT JOIN fact_activity f ON f.transaction_id = s.id
LEFT JOIN dim_customer d ON d.customer_sk = f.customer_sk
GROUP BY s.id
HAVING COUNT(d.customer_sk) <> 1;
```

## 4. Reconcile the money independently

| Step | Change to count | Change to amount |
|---|---:|---:|
| [Full file](data/full.csv) after removing duplicate B002 and rejecting malformed B005 | +10 | +1,317.25 |
| [Changes](data/incremental.csv) to B001 and B010 | 0 | +157.25 |
| B006 once, B007 and late B009 | +3 | +965.50 |
| Stale B001, repeated B006 and negative B008 | 0 | 0.00 |
| **Current snapshot** | **13** | **2,440.00** |

B009 has an old timestamp but a previously unseen ID. A global latest timestamp filter would lose this transaction. Changing the segment alone must preserve the final count and amount.

## 5. Recovery and monitoring plan

- If a customer has no covering interval, inspect the earliest effective date and supply complete history before retrying the incomplete batch.
- If the dimension succeeds and fact publication fails, rebuild the join from complete inputs. Check one current dimension row per customer, unique transaction IDs and equal fact and Silver totals before marking the batch complete.
- Inspect the Spark window sort and the join by customer for skew. Monitor rejected rows, unmatched facts, duplicate fact keys and batch age. [Delta tests](integration/test_delta.py) illustrate the late correction.

**Separate streaming example.** [stream.py](integration/stream.py) uses an event-time watermark for deduplication. The batch history calculation relies on effective dates and can revise older classifications.
