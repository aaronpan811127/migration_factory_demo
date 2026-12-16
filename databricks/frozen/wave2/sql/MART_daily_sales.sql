CREATE OR REPLACE TABLE MART_DAILY_SALES AS
SELECT order_date, category, COUNT(DISTINCT order_id) AS orders, SUM(quantity) AS units,
       ROUND(SUM(line_amount), 2) AS revenue
FROM INT_ORDER_LINES
GROUP BY order_date, category;
