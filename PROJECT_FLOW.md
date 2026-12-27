# Banking lakehouse | Which segment owned a transaction on January 2?

[Overview](README.md) · [Batch orchestration](adf/PL_Main.json) · [Delta implementation](notebooks/lake.py) · [History views](sql/customer_history.sql)

**Scenario.** A customer upgrades twice. The second upgrade reaches the bank first. A report that joins every payment to the current customer segment would move older transactions into the wrong segment.

**Expected result.** Transaction B003 keeps its amount of **75.25** and moves from Standard to Plus once the missing effective date arrives. The following design uses the synthetic customer and transaction files.

## 1. Follow the batch

```mermaid
flowchart TD
    A["Immutable transaction folder"] --> B{"Batch already complete?"}
    B -->|Yes| C["Skip replay"]
    B -->|No| D["Read Bronze files"]
    D --> E{"Validate transaction versions"}
    E -->|Invalid row| Q["Quarantine"]
    E -->|Conflict| X["Stop batch"]
    E -->|Accepted| F["Silver transaction snapshot"]
    G["Customer changes in effective date order"] --> H["Build SCD Type 2 intervals"]
    H --> I["Match on customer and business date"]
    F --> I
    I --> J{"Exactly one match per transaction?"}
    J -->|No| X
    J -->|Yes| K["Publish dimension and refresh facts"]
```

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
