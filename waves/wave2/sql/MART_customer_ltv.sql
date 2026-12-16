CREATE OR REPLACE TABLE MART_CUSTOMER_LTV (
  customer_id NUMBER, country VARCHAR, ltv NUMBER(14,2), segment VARCHAR
);

INSERT INTO MART_CUSTOMER_LTV
SELECT customer_id, country, total_amount AS ltv,
       CASE WHEN total_amount >= {{vip_threshold}} THEN 'VIP'
            WHEN order_count >= 3 THEN 'REPEAT' ELSE 'STANDARD' END AS segment
FROM INT_CUSTOMER_ORDERS;
