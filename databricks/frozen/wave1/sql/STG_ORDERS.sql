-- Converted from Talend job STG_ORDERS (talend_project/process/STG_ORDERS_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose

CREATE OR REPLACE TABLE STG_ORDERS AS
SELECT order_id, customer_id, order_date, status
FROM RAW_ORDERS
WHERE status <> 'CANCELLED'
  AND order_date <= '{{load_date}}';
