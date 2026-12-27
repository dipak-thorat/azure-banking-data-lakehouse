-- Unity Catalog example. Run as the catalog owner after reviewing group membership.
GRANT USE CATALOG ON CATALOG portfolio_dev TO `portfolio_analysts`;
GRANT USE SCHEMA ON SCHEMA portfolio_dev.azure_banking_data_lakehouse TO `portfolio_analysts`;
GRANT SELECT ON TABLE portfolio_dev.azure_banking_data_lakehouse.gold_daily TO `portfolio_analysts`;
-- Review inherited permissions before granting access. Raw customer data stays restricted.
