-- Converted from Talend job INT_ORDER_LINES (talend_project/process/INT_ORDER_LINES_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose

CREATE OR REPLACE TABLE INT_ORDER_LINES AS
SELECT o.order_id, o.customer_id, o.order_date, i.line_no, i.product_id, p.category,
       i.quantity, ROUND(i.quantity * i.unit_price * (1 - i.discount), 2) AS line_amount
FROM STG_ORDERS o
JOIN STG_ORDER_ITEMS i ON i.order_id = o.order_id
JOIN STG_PRODUCTS p ON p.product_id = i.product_id;
