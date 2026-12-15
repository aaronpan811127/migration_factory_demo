# Discovery report: `talend_project`

- Entry job: `MASTER_NIGHTLY`; schedule: `0 30 2 * * ?` (Europe/Amsterdam)
- Jobs: 12 (10 SQL, 2 orchestrators)
- Migrated (in entry orchestration): 9; orphans: LEGACY_CLEANUP
- Source tables: RAW_CUSTOMERS, RAW_ORDERS, RAW_ORDER_ITEMS, RAW_PRODUCTS
- Target tables: STG_CUSTOMERS, STG_PRODUCTS, STG_ORDERS, STG_ORDER_ITEMS, INT_ORDER_LINES, INT_CUSTOMER_ORDERS, MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY
- Talend sequential order respects data dependencies: yes

## Jobs

| Job | Type | Depth | Components | Reads | Writes | Context | Depends on |
|---|---|---|---|---|---|---|---|
| `INT_CUSTOMER_ORDERS` | sql | 1 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeRow, tSnowflakeClose | STG_CUSTOMERS, STG_ORDERS | INT_CUSTOMER_ORDERS | - | STG_CUSTOMERS, STG_ORDERS |
| `INT_ORDER_LINES` | sql | 1 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose | STG_ORDERS, STG_ORDER_ITEMS, STG_PRODUCTS | INT_ORDER_LINES | - | STG_ORDERS, STG_ORDER_ITEMS, STG_PRODUCTS |
| `LEGACY_CLEANUP` | sql | - | tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose | RAW_CUSTOMERS | TMP_LEGACY_EXPORT | - | - |
| `MART_CUSTOMER_LTV` | sql | 2 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose | INT_CUSTOMER_ORDERS, INT_ORDER_LINES, STG_CUSTOMERS | MART_CUSTOMER_LTV | - | INT_CUSTOMER_ORDERS, INT_ORDER_LINES, STG_CUSTOMERS |
| `MART_DAILY_SALES` | sql | 2 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeRow, tSnowflakeClose | INT_ORDER_LINES | MART_DAILY_SALES | - | INT_ORDER_LINES |
| `MASTER_NIGHTLY` | orchestrator | - | tRunJob, tRunJob, tRunJob, tRunJob, tRunJob, tRunJob | - | ORCH_STAGING, INT_ORDER_LINES, INT_CUSTOMER_ORDERS, MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY | load_date=2026-12-01 | - |
| `ORCH_STAGING` | orchestrator | - | tRunJob, tRunJob, tRunJob, tRunJob | - | STG_CUSTOMERS, STG_PRODUCTS, STG_ORDERS, STG_ORDER_ITEMS | - | - |
| `RPT_EXEC_SUMMARY` | sql | 3 | tSnowflakeConnection, tSnowflakeRow, tJava, tSnowflakeClose | MART_CUSTOMER_LTV, MART_DAILY_SALES | RPT_EXEC_SUMMARY | load_date=2026-12-01 | MART_CUSTOMER_LTV, MART_DAILY_SALES |
| `STG_CUSTOMERS` | sql | 0 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose | RAW_CUSTOMERS | STG_CUSTOMERS | - | - |
| `STG_ORDERS` | sql | 0 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose | RAW_ORDERS | STG_ORDERS | load_date=2026-12-01 | - |
| `STG_ORDER_ITEMS` | sql | 0 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose | RAW_ORDER_ITEMS | STG_ORDER_ITEMS | - | - |
| `STG_PRODUCTS` | sql | 0 | tSnowflakeConnection, tSnowflakeRow, tSnowflakeClose | RAW_PRODUCTS | STG_PRODUCTS | - | - |

## Orchestrations (flattened)

- `MASTER_NIGHTLY`: STG_CUSTOMERS → STG_PRODUCTS → STG_ORDERS → STG_ORDER_ITEMS → INT_ORDER_LINES → INT_CUSTOMER_ORDERS → MART_DAILY_SALES → MART_CUSTOMER_LTV → RPT_EXEC_SUMMARY
- `ORCH_STAGING`: STG_CUSTOMERS → STG_PRODUCTS → STG_ORDERS → STG_ORDER_ITEMS

## Conversion risks

| Job | Risk | Detail | Mitigation |
|---|---|---|---|
| `MART_DAILY_SALES` | grant_in_sql | GRANT SELECT ON TABLE MART_DAILY_SALES TO ROLE ANALYST | kept (no-op in sim); move to IaC at go-live |
| `RPT_EXEC_SUMMARY` | unhandled_component | System.out.println("AUDIT job=" + jobName + " load_date=" + context.load_date + " rows=" + ((Integer)globalMap.get("tSno | tJava audit print -> runner --audit |
| `RPT_EXEC_SUMMARY` | context_in_sql | load_date | {{x}} + --param x={{job.parameters.x}}; fixed date default should become {{job.trigger.time.iso_date}} at go-live |
| `STG_ORDERS` | context_in_sql | load_date | {{x}} + --param x={{job.parameters.x}}; fixed date default should become {{job.trigger.time.iso_date}} at go-live |
| `LEGACY_CLEANUP` | orphan_job | not reachable from any scheduled job; not migrated | - |
