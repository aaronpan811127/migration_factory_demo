CREATE OR REPLACE TABLE INT_ORDER_LINES AS
SELECT o.order_id, o.customer_id, o.order_date, i.product_id, p.category, i.quantity,
       ROUND(i.quantity * p.unit_price * (1 - i.discount), 2) AS line_amount
FROM STG_ORDERS o
JOIN STG_ORDER_ITEMS i ON i.order_id = o.order_id
JOIN STG_PRODUCTS p ON p.product_id = i.product_id
WHERE o.status IN ('SHIPPED', 'DELIVERED');
