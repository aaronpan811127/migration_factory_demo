CREATE OR REPLACE TABLE STG_CUSTOMERS AS
SELECT customer_id, UPPER(TRIM(first_name)) AS first_name, UPPER(TRIM(last_name)) AS last_name,
       LOWER(email) AS email, country, CAST(signup_date AS DATE) AS signup_date
FROM RAW_CUSTOMERS
WHERE customer_id IS NOT NULL;
