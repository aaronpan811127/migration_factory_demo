# Wave plan

Entry job `MASTER_NIGHTLY`, MIN_WAVE=2, 3 waves. Not migrated (orphans, decommission candidates): LEGACY_CLEANUP.

## Wave 1

- Jobs: `STG_CUSTOMERS`, `STG_PRODUCTS`, `STG_ORDERS`, `STG_ORDER_ITEMS` (depth 0)
- Tables: STG_CUSTOMERS, STG_PRODUCTS, STG_ORDERS, STG_ORDER_ITEMS
- Upstream tables: RAW_CUSTOMERS, RAW_ORDERS, RAW_ORDER_ITEMS, RAW_PRODUCTS (from waves source)
- Risks: context_in_sql STG_ORDERS
- Entry criteria: framework and baseline on base branch; rebuilt databases reconcile to baseline; upstream tables owned by migrated waves or source tables: RAW_CUSTOMERS, RAW_ORDERS, RAW_ORDER_ITEMS, RAW_PRODUCTS
- Cutover (hybrid): MASTER_NIGHTLY calls Databricks run-now on talend_migration_wave1 (waves 1..1) and keeps tRunJobs only for: INT_ORDER_LINES, INT_CUSTOMER_ORDERS, MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY
- Still on Talend after cutover: INT_ORDER_LINES, INT_CUSTOMER_ORDERS, MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY

## Wave 2

- Jobs: `INT_ORDER_LINES`, `INT_CUSTOMER_ORDERS` (depth 1)
- Tables: INT_ORDER_LINES, INT_CUSTOMER_ORDERS
- Upstream tables: STG_CUSTOMERS, STG_ORDERS, STG_ORDER_ITEMS, STG_PRODUCTS (from waves 1)
- Risks: none
- Entry criteria: base branch contains frozen waves 1..1; previous wave cut over and reconciled end to end; upstream tables owned by migrated waves or source tables: STG_CUSTOMERS, STG_ORDERS, STG_ORDER_ITEMS, STG_PRODUCTS
- Cutover (hybrid): MASTER_NIGHTLY calls Databricks run-now on talend_migration_wave2 (waves 1..2) and keeps tRunJobs only for: MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY
- Still on Talend after cutover: MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY

## Wave 3 (final)

- Jobs: `MART_DAILY_SALES`, `MART_CUSTOMER_LTV`, `RPT_EXEC_SUMMARY` (depth 2, 3)
- Tables: MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY
- Upstream tables: INT_CUSTOMER_ORDERS, INT_ORDER_LINES, STG_CUSTOMERS (from waves 1, 2)
- Risks: grant_in_sql MART_DAILY_SALES; unhandled_component RPT_EXEC_SUMMARY; context_in_sql RPT_EXEC_SUMMARY
- Entry criteria: base branch contains frozen waves 1..2; previous wave cut over and reconciled end to end; upstream tables owned by migrated waves or source tables: INT_CUSTOMER_ORDERS, INT_ORDER_LINES, STG_CUSTOMERS
- Cutover (final): Databricks job talend_migration_wave3 (all waves) takes the schedule; Talend trigger on MASTER_NIGHTLY disabled
- Still on Talend after cutover: nothing
