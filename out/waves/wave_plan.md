# Migration wave plan

Entry job `master_nightly`, minimum wave size 2, 2 waves.

## Wave 1 (hybrid cutover)

- Depth levels: [0, 1]
- Jobs: `STG_load_customers` (d0), `STG_load_products` (d0), `STG_load_orders` (d0), `STG_load_order_items` (d0), `INT_order_lines` (d1)
- Target tables: STG_CUSTOMERS, STG_PRODUCTS, STG_ORDERS, STG_ORDER_ITEMS, INT_ORDER_LINES
- Upstream tables: RAW_CUSTOMERS, RAW_ORDERS, RAW_ORDER_ITEMS, RAW_PRODUCTS
- Risks: context_in_sql in `STG_load_orders`; comment_contains_semicolon in `STG_load_orders`
- Entry criteria: Source tables present and matching the baseline; Converter self-checks pass; Validation reconciles all wave tables against the Talend baseline
- Cutover: tRunJobs for this wave's jobs in `master_nightly` replaced by one Databricks run-now call; Talend keeps the schedule

## Wave 2 (final cutover)

- Depth levels: [2, 3, 4]
- Jobs: `INT_customer_orders` (d2), `MART_daily_sales` (d2), `MART_customer_ltv` (d3), `RPT_exec_summary` (d4)
- Target tables: INT_CUSTOMER_ORDERS, MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY
- Upstream tables: INT_ORDER_LINES, STG_CUSTOMERS
- Risks: context_in_sql in `MART_customer_ltv`; unsupported_component in `MART_daily_sales`; grant_statement in `RPT_exec_summary`; comment_contains_semicolon in `RPT_exec_summary`
- Entry criteria: Wave 1 merged and tagged frozen; Upstream tables produced by frozen waves reconcile; Converter self-checks pass; Validation reconciles all wave tables against the Talend baseline
- Cutover: Databricks job owns the schedule; Talend trigger on `master_nightly` disabled

## Excluded

Orphan jobs (not run by the entry job) stay on Talend for owner review: `LEGACY_cleanup_tmp`
