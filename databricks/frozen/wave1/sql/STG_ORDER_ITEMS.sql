-- Converted from Talend job STG_ORDER_ITEMS (talend_project/process/STG_ORDER_ITEMS_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose

CREATE OR REPLACE TABLE STG_ORDER_ITEMS AS
SELECT order_id, line_no, product_id, quantity, unit_price, COALESCE(discount, 0) AS discount
FROM RAW_ORDER_ITEMS
WHERE quantity > 0;
