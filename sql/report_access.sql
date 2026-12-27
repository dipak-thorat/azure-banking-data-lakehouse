-- Databricks SQL example. Use a separate reporting schema with no inherited raw grants.
CREATE OR REPLACE VIEW portfolio_dev.reporting.activity AS
SELECT f.business_date, f.product_type, d.segment, COUNT(*) AS records, SUM(f.amount) AS total
FROM portfolio_dev.azure_banking_data_lakehouse.fact_activity f JOIN portfolio_dev.azure_banking_data_lakehouse.dim_customer d USING (customer_sk)
GROUP BY f.business_date, f.product_type, d.segment;
GRANT USE CATALOG ON CATALOG portfolio_dev TO `banking_analysts`;
GRANT USE SCHEMA ON SCHEMA portfolio_dev.reporting TO `banking_analysts`;
GRANT SELECT ON TABLE portfolio_dev.reporting.activity TO `banking_analysts`;

-- Project the existing fact onto a star without copying transaction rows.
CREATE OR REPLACE VIEW portfolio_dev.reporting.dim_day AS
SELECT DISTINCT business_date, year(business_date) AS calendar_year,
       month(business_date) AS month_number
FROM portfolio_dev.azure_banking_data_lakehouse.fact_activity;
CREATE OR REPLACE VIEW portfolio_dev.reporting.dim_product AS
SELECT DISTINCT product_type FROM portfolio_dev.azure_banking_data_lakehouse.fact_activity;
