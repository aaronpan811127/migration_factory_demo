CREATE OR REPLACE TABLE RPT_EXEC_SUMMARY AS
SELECT l.country, COUNT(*) AS customers, ROUND(SUM(l.ltv), 2) AS total_ltv,
       SUM(CASE WHEN l.segment = 'VIP' THEN 1 ELSE 0 END) AS vip_customers,
       (SELECT ROUND(SUM(revenue), 2) FROM MART_DAILY_SALES) AS company_revenue
FROM MART_CUSTOMER_LTV l
GROUP BY l.country;
