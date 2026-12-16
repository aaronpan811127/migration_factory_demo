CREATE OR REPLACE TABLE STG_PRODUCTS AS
SELECT product_id, product_name, category, CAST(unit_price AS NUMBER(12,2)) AS unit_price
FROM RAW_PRODUCTS;
