CREATE OR REPLACE TABLE INT_CUSTOMER_ORDERS AS
SELECT c.customer_id, c.country, COUNT(DISTINCT l.order_id) AS order_count,
       ROUND(SUM(l.line_amount), 2) AS total_amount, MIN(l.order_date) AS first_order_date,
       MAX(l.order_date) AS last_order_date
FROM STG_CUSTOMERS c
JOIN INT_ORDER_LINES l ON l.customer_id = c.customer_id
GROUP BY c.customer_id, c.country;
