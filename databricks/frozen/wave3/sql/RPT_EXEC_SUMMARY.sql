-- Converted from Talend job RPT_EXEC_SUMMARY (talend_project/process/RPT_EXEC_SUMMARY_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tJava, tSnowflakeClose

CREATE OR REPLACE TABLE RPT_EXEC_SUMMARY AS
SELECT '{{load_date}}' AS report_date, s.category,
       SUM(s.orders) AS orders, ROUND(SUM(s.revenue), 2) AS revenue,
       (SELECT COUNT(*) FROM MART_CUSTOMER_LTV WHERE lifetime_value > 1000) AS high_value_customers
FROM MART_DAILY_SALES s
GROUP BY s.category;
