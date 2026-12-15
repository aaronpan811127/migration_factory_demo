# Discovery report

Entry job: `master_nightly`. Schedule: `master_nightly` `0 0 2 * * ?` (America/New_York)

13 jobs: 10 SQL, 3 orchestrators. 9 SQL jobs in migration scope, 9 target tables.

## Jobs

| Job | Type | Components | Reads | Writes | Context in SQL |
|---|---|---|---|---|---|
| `INT_customer_orders` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | STG_CUSTOMERS, INT_ORDER_LINES | INT_CUSTOMER_ORDERS | - |
| `INT_order_lines` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | STG_ORDERS, STG_ORDER_ITEMS, STG_PRODUCTS | INT_ORDER_LINES | - |
| `LEGACY_cleanup_tmp` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | RAW_ORDERS | TMP_LEGACY_ORDERS | - |
| `MART_customer_ltv` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | INT_CUSTOMER_ORDERS | MART_CUSTOMER_LTV | vip_threshold |
| `MART_daily_sales` | sql | tJava, tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | INT_ORDER_LINES | MART_DAILY_SALES | - |
| `RPT_exec_summary` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | MART_DAILY_SALES, MART_CUSTOMER_LTV | RPT_EXEC_SUMMARY | - |
| `STG_load_customers` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | RAW_CUSTOMERS | STG_CUSTOMERS | - |
| `STG_load_order_items` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | RAW_ORDER_ITEMS | STG_ORDER_ITEMS | - |
| `STG_load_orders` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | RAW_ORDERS | STG_ORDERS | load_start_date |
| `STG_load_products` | sql | tSnowflakeClose, tSnowflakeConnection, tSnowflakeRow | RAW_PRODUCTS | STG_PRODUCTS | - |
| `master_nightly` | orchestrator | tRunJob | - | - | - |
| `orch_marts` | orchestrator | tRunJob | - | - | - |
| `orch_staging` | orchestrator | tRunJob | - | - | - |

## Orchestration (Talend sequential order)

- `master_nightly`: `STG_load_customers` → `STG_load_products` → `STG_load_orders` → `STG_load_order_items` → `INT_order_lines` → `INT_customer_orders` → `MART_daily_sales` → `MART_customer_ltv` → `RPT_exec_summary`
- `orch_marts`: `INT_order_lines` → `INT_customer_orders` → `MART_daily_sales` → `MART_customer_ltv` → `RPT_exec_summary`
- `orch_staging`: `STG_load_customers` → `STG_load_products` → `STG_load_orders` → `STG_load_order_items`

## Job dependencies (from lineage)

- `INT_order_lines` → `INT_customer_orders`
- `STG_load_customers` → `INT_customer_orders`
- `STG_load_order_items` → `INT_order_lines`
- `STG_load_orders` → `INT_order_lines`
- `STG_load_products` → `INT_order_lines`
- `INT_customer_orders` → `MART_customer_ltv`
- `INT_order_lines` → `MART_daily_sales`
- `MART_customer_ltv` → `RPT_exec_summary`
- `MART_daily_sales` → `RPT_exec_summary`

Source tables: RAW_CUSTOMERS, RAW_ORDERS, RAW_ORDER_ITEMS, RAW_PRODUCTS

## Risks

- **context_in_sql** `MART_customer_ltv`: {"variable": "vip_threshold", "default": "2000"}
- **unsupported_component** `MART_daily_sales`: {"component": "tJava", "unique_name": "tJava_1", "detail": "System.out.println(\"[AUDIT] MART_daily_sales loaded at \" + TalendDate.getDate(\"yyyy-MM-dd HH:mm:ss\"));"}
- **grant_statement** `RPT_exec_summary`: {"statement": "GRANT SELECT ON TABLE RPT_EXEC_SUMMARY TO ROLE ANALYST"}
- **comment_contains_semicolon** `RPT_exec_summary`: {"component": "tSnowflakeRow_1"}
- **context_in_sql** `STG_load_orders`: {"variable": "load_start_date", "default": "2024-01-01"}
- **comment_contains_semicolon** `STG_load_orders`: {"component": "tSnowflakeRow_1"}
- **orphan_job** `LEGACY_cleanup_tmp`: {"detail": "not called by any tRunJob; excluded from migration"}

## Ordering check

No ordering violations: Talend's sequential order respects every data dependency.
