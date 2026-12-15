-- Converted from Talend job STG_PRODUCTS (talend_project/process/STG_PRODUCTS_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose

CREATE OR REPLACE TABLE STG_PRODUCTS AS
SELECT product_id, category, COALESCE(list_price, 0) AS list_price
FROM RAW_PRODUCTS
WHERE active = 1;
