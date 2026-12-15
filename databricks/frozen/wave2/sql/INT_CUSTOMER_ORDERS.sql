-- Converted from Talend job INT_CUSTOMER_ORDERS (talend_project/process/INT_CUSTOMER_ORDERS_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tSnowflakeRow, tSnowflakeClose

CREATE OR REPLACE TABLE INT_CUSTOMER_ORDERS (
  customer_id INTEGER,
  order_count INTEGER,
  first_order_date VARCHAR,
  last_order_date VARCHAR
);

INSERT INTO INT_CUSTOMER_ORDERS
SELECT o.customer_id, COUNT(*) AS order_count, MIN(o.order_date), MAX(o.order_date)
FROM STG_ORDERS o
JOIN STG_CUSTOMERS c ON c.customer_id = o.customer_id
GROUP BY o.customer_id;
