CREATE OR REPLACE TABLE STG_ORDERS AS
SELECT order_id, customer_id, CAST(order_date AS DATE) AS order_date, UPPER(status) AS status
FROM RAW_ORDERS
WHERE order_date >= '{{load_start_date}}' AND status <> 'test';
