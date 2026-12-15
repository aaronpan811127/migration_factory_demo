-- Converted from Talend job MART_CUSTOMER_LTV (talend_project/process/MART_CUSTOMER_LTV_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose

CREATE OR REPLACE TABLE MART_CUSTOMER_LTV AS
SELECT c.customer_id, c.country, c.segment, co.order_count,
       ROUND(COALESCE(SUM(l.line_amount), 0), 2) AS lifetime_value
FROM INT_CUSTOMER_ORDERS co
JOIN STG_CUSTOMERS c ON c.customer_id = co.customer_id
LEFT JOIN INT_ORDER_LINES l ON l.customer_id = co.customer_id
GROUP BY c.customer_id, c.country, c.segment, co.order_count;
