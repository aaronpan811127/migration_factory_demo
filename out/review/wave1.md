# Wave 1 review — run 20261215-2148 (hybrid cutover)

Branch `factory/20261215-2148/wave-1` · compare: https://github.com/aaronpan811127/migration_factory_demo/compare/main...factory/20261215-2148/wave-1

## Jobs → Databricks job `factory-20261215-2148-wave1`

| Talend job | Task key | Depends on | Target table |
|---|---|---|---|
| STG_load_customers | STG_load_customers | — | STG_CUSTOMERS |
| STG_load_products | STG_load_products | — | STG_PRODUCTS |
| STG_load_orders | STG_load_orders | — | STG_ORDERS |
| STG_load_order_items | STG_load_order_items | — | STG_ORDER_ITEMS |
| INT_order_lines | INT_order_lines | STG_load_order_items, STG_load_orders, STG_load_products | INT_ORDER_LINES |

Job parameter: `load_start_date` (default `2024-01-01`). No schedule (Talend keeps it; checked by `schedule_only_on_final_wave`).

## Setup
`execute.py 1 --rebuild --prepare-only` exit 0: sources match the baseline; prod stand-in reconciles all 9 tables (`out/recon/wave1_prepare.json`).

## Reconciliation (validation attempt 1 — `out/validation/wave1.json`, `out/recon/wave1_attempt1.json`)

| Table | L0 | L1 | L2 | L3 | L4 |
|---|---|---|---|---|---|
| STG_CUSTOMERS | pass | pass | pass | pass | pass |
| STG_PRODUCTS | pass | pass | pass | pass | pass |
| STG_ORDERS | pass | pass | pass | pass | pass |
| STG_ORDER_ITEMS | pass | pass | pass | pass | pass |
| INT_ORDER_LINES | pass | pass | pass | pass | pass |

Static checks: conversion_self_checks, every_job_has_task, depends_on_matches_lineage, sql_parameters_and_risks, schedule_only_on_final_wave — all ok. Both isolated runs SUCCESS.

## Attempts
- Convert attempt 1: 0 self-check errors.
- Validate attempt 1: PASS, failing set empty.
- 1 of 3 shared attempts used; no self-corrections needed.

## Converter diff vs `tools/convert.py`
None — `waves/wave1/convert.py` is an unmodified copy. No entries added to `out/conversion/converter_changes.md`.

## Escalations
None.

## Risks handled
- `${context.load_start_date}` in STG_load_orders → `'{{load_start_date}}'` in SQL, passed by the task as `--param load_start_date={{job.parameters.load_start_date}}` (job parameter). Verified by `sql_parameters_and_risks` and STG_ORDERS L2/L3 match.
- `--` comment containing `;` in STG_load_orders: comment stripped before statement split; output is a single `CREATE OR REPLACE TABLE STG_ORDERS` statement, no empty/partial statements (L1–L3 pass).

## Backport candidates
None (no converter changes; no frozen waves yet).

## Cutover plan (hybrid)
- In `master_nightly`, the 5 tRunJobs for the wave 1 jobs are replaced by one Databricks run-now of `factory-20261215-2148-wave1` (`talend_project/hybrid/master_nightly_wave1.json`).
- Talend keeps the schedule and runs the wave 2 jobs (INT_customer_orders, MART_daily_sales, MART_customer_ltv, RPT_exec_summary) after the Databricks run succeeds.
- After the run, all 9 target tables are reconciled end to end (`out/recon/wave1_e2e.json`) and `databricks/frozen/wave1/` is frozen with `MANIFEST.json`.
- Retries: each task has max_retries=1; the execute run injects one transient fault per task to exercise them.

## Recommendation
Approve cutover — every check passed.

## Decision
Approve cutover — approved by the user via the review step on 2026-12-15T23:54:37Z.
