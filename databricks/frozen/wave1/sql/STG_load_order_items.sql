CREATE OR REPLACE TABLE STG_ORDER_ITEMS AS
SELECT order_item_id, order_id, product_id, quantity, CAST(discount AS NUMBER(5,2)) AS discount
FROM RAW_ORDER_ITEMS
WHERE quantity > 0;
