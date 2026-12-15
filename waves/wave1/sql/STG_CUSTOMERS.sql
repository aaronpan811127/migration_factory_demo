-- Converted from Talend job STG_CUSTOMERS (talend_project/process/STG_CUSTOMERS_0.1.item)
-- Components: tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose

CREATE OR REPLACE TABLE STG_CUSTOMERS AS
SELECT customer_id, TRIM(UPPER(country)) AS country, segment, signup_date
FROM (
  SELECT customer_id, country, segment, signup_date,
         ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
  FROM RAW_CUSTOMERS
  WHERE is_test = 0
) t
WHERE rn = 1;
