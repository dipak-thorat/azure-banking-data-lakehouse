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
