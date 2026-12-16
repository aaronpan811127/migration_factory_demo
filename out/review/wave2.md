# Wave 2 review — run 20261215-2148 (final cutover)

Branch `factory/20261215-2148/wave-2` · compare: https://github.com/aaronpan811127/migration_factory_demo/compare/main...factory/20261215-2148/wave-2

## Jobs → Databricks job `factory-20261215-2148-wave2` (9 tasks)

| Talend job | Task key | Depends on | Target table | Origin |
|---|---|---|---|---|
| STG_load_customers | STG_load_customers | — | STG_CUSTOMERS | frozen wave 1 (unchanged) |
| STG_load_products | STG_load_products | — | STG_PRODUCTS | frozen wave 1 (unchanged) |
| STG_load_orders | STG_load_orders | — | STG_ORDERS | frozen wave 1 (unchanged) |
| STG_load_order_items | STG_load_order_items | — | STG_ORDER_ITEMS | frozen wave 1 (unchanged) |
| INT_order_lines | INT_order_lines | STG_load_order_items, STG_load_orders, STG_load_products | INT_ORDER_LINES | frozen wave 1 (unchanged) |
| INT_customer_orders | INT_customer_orders | INT_order_lines, STG_load_customers | INT_CUSTOMER_ORDERS | wave 2 |
| MART_daily_sales | MART_daily_sales | INT_order_lines | MART_DAILY_SALES | wave 2 |
| MART_customer_ltv | MART_customer_ltv | INT_customer_orders | MART_CUSTOMER_LTV | wave 2 |
| RPT_exec_summary | RPT_exec_summary | MART_customer_ltv, MART_daily_sales | RPT_EXEC_SUMMARY | wave 2 |

Job parameters: `load_start_date` (default `2024-01-01`), `vip_threshold` (default `2000`).
Schedule: Quartz `0 0 2 * * ?`, `America/New_York`, `PAUSED` (checked by `schedule_only_on_final_wave`). Each task max_retries=1.

## Setup
`execute.py 2 --rebuild --prepare-only` exit 0: sources match the baseline; prod stand-in (frozen wave 1 + Talend) reconciles all 9 tables (`out/recon/wave2_prepare.json`).

## Reconciliation (validation attempt 1 — `out/validation/wave2.json`, `out/recon/wave2_attempt1.json`)

| Table | L0 | L1 | L2 | L3 | L4 | L5 |
|---|---|---|---|---|---|---|
| STG_CUSTOMERS (frozen) | pass | pass | pass | pass | pass | — |
| STG_PRODUCTS (frozen) | pass | pass | pass | pass | pass | — |
| STG_ORDERS (frozen) | pass | pass | pass | pass | pass | — |
| STG_ORDER_ITEMS (frozen) | pass | pass | pass | pass | pass | — |
| INT_ORDER_LINES (frozen) | pass | pass | pass | pass | pass | — |
| INT_CUSTOMER_ORDERS | pass | pass | pass | pass | pass | — |
| MART_DAILY_SALES | pass | pass | pass | pass | pass | pass |
| MART_CUSTOMER_LTV | pass | pass | pass | pass | pass | pass |
| RPT_EXEC_SUMMARY | pass | pass | pass | pass | pass | pass |

Static checks: conversion_self_checks, every_job_has_task, depends_on_matches_lineage, sql_parameters_and_risks, schedule_only_on_final_wave — all ok. Both isolated runs SUCCESS. Frozen wave 1 tables unchanged; source drift none.

## Attempts
- Convert attempt 1: 0 self-check errors.
- Validate attempt 1: PASS, failing set empty.
- 1 of 3 shared attempts used; no self-corrections needed.

## Converter diff vs `databricks/frozen/wave1/convert.py`
None — `waves/wave2/convert.py` is an unmodified copy. No entries added to `out/conversion/converter_changes.md`.

## Escalations
None.

## Risks handled
- **tJava audit in MART_daily_sales** (unsupported component) → task parameter `--audit MART_daily_sales` handled by `run_snowflake_sql.py`.
- **`${context.vip_threshold}` in MART_customer_ltv** → `{{vip_threshold}}` in SQL, passed as `--param vip_threshold={{job.parameters.vip_threshold}}` (job parameter, default 2000). MART_CUSTOMER_LTV `segment` matches at L2/L3.
- **Inline GRANT in RPT_exec_summary** → removed from SQL and recorded in `grants_moved_to_iac` (`GRANT SELECT ON TABLE RPT_EXEC_SUMMARY TO ROLE ANALYST`); must be applied via IaC before go-live.
- **`--` comment containing `;` in RPT_exec_summary** (`-- exec KPI rollup; one row per country; ...`) → comment stripped before statement split; output is one `CREATE OR REPLACE TABLE` statement.
- **Two-statement CREATE + INSERT in MART_customer_ltv** → both statements emitted in order; L1 count exact (no double insert), L4 idempotent (CREATE OR REPLACE resets before INSERT).

## Backport candidates
None (no converter changes).

## Cutover plan (final)
- `factory-20261215-2148-wave2` (all 9 tasks) replaces `factory-20261215-2148-wave1`, which is retired.
- The wave 2 job owns the Quartz schedule `0 0 2 * * ?` America/New_York, deployed **PAUSED** until go-live.
- The Talend trigger on `master_nightly` is disabled (`talend_project/hybrid/master_nightly_wave2.json`).
- After the run, all 9 target tables are reconciled end to end (`out/recon/wave2_e2e.json`) and `databricks/frozen/wave2/` is frozen with `MANIFEST.json`.
- Retries: the execute run injects one transient fault per task; max_retries=1 covers it.
- Simulation note: the sandbox's job registry (`sim/dbx_registry.json`) starts empty, so `retired_job_id` may be null and job IDs restart at 1001 — expected in sim.
- Before go-live: apply the moved GRANT via IaC, then unpause the schedule.

## Recommendation
Approve cutover — every check passed.

## Decision
Approve cutover — approved by the user via the review step on 2026-12-16T00:25:34Z.

## Execution (cutover)
- `execute.py 2 MART_customer_ltv`: job `factory-20261215-2148-wave2` created (sim job_id 1001), run 5004 SUCCESS in 0.249s.
- Injected transient fault on MART_customer_ltv: failed attempt 1, retried, SUCCESS attempt 2.
- `retired_job_id`: null — expected in simulation (sandbox registry starts empty; IDs restart at 1001).
- Talend `master_nightly` trigger disabled; schedule owner databricks (`talend_project/hybrid/master_nightly_wave2.json`).
- End-to-end reconciliation: all 9 tables pass (`out/recon/wave2_e2e.json`). Frozen to `databricks/frozen/wave2/` with `MANIFEST.json`.
