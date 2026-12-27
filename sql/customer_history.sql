-- SQLite. Rebuild SCD Type 2 intervals from effective-dated changes.
CREATE VIEW customer_history AS
SELECT customer_id, segment, valid_from,
       LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS valid_to
FROM customer_changes;

CREATE VIEW masked_activity AS
SELECT s.id, '****' || substr(s.entity, -2) AS masked_customer,
       s.business_date, h.segment, s.amount_cents
FROM silver AS s
LEFT JOIN customer_history AS h ON s.entity = h.customer_id
 AND s.business_date >= h.valid_from
 AND (s.business_date < h.valid_to OR h.valid_to IS NULL);

CREATE VIEW dim_customer AS
SELECT customer_id || '/' || valid_from AS customer_sk, customer_id,
       segment, valid_from, valid_to, CASE WHEN valid_to IS NULL THEN 1 ELSE 0 END AS is_current
FROM customer_history;

CREATE VIEW fact_activity AS
SELECT s.id AS transaction_id, d.customer_sk, s.business_date, s.category, s.amount_cents
FROM silver s LEFT JOIN dim_customer d ON s.entity=d.customer_id
AND s.business_date>=d.valid_from AND (d.valid_to IS NULL OR s.business_date<d.valid_to);
