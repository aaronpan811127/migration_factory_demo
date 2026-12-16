# Talend → Databricks Workflows migration report (run 20261215-2148)

**Result:** all 9 in-scope Talend SQL jobs behind `master_nightly` were migrated to Databricks Workflows in 2 waves.
Every target table reconciles with the Talend baseline end to end. Nothing was escalated and no self-correction was needed.

**Modes:** Snowflake **simulated** (SQLite stand-in), Databricks **simulated** (local Jobs runner). No `.env` was provided,
so no real system was read or written, and there are no clones or jobs to clean up.

## Run

| | |
|---|---|
| Repo | https://github.com/aaronpan811127/migration_factory_demo |
| Starting `main` | `9baf54a` (README only) |
| Repo skills | none (`.claude/skills/` absent). Every step followed the workflow's built-in Details |
| Repo scripts at start | none; all generated this run |
| Entry job | `master_nightly`, Quartz `0 0 2 * * ?` America/New_York |
| Scope | 9 SQL jobs, 9 target tables, 4 RAW sources; orphan `LEGACY_cleanup_tmp` excluded |

### Pull requests (all merged without change requests)

| PR | Step | Review rounds |
|---|---|---|
| [#2](https://github.com/aaronpan811127/migration_factory_demo/pull/2) | Repo layout | 0 |
| [#3](https://github.com/aaronpan811127/migration_factory_demo/pull/3) | Talend estate + Snowflake stand-in | 0 |
| [#4](https://github.com/aaronpan811127/migration_factory_demo/pull/4) | Discovery | 0 |
| [#5](https://github.com/aaronpan811127/migration_factory_demo/pull/5) | Wave plan | 0 |
| [#6](https://github.com/aaronpan811127/migration_factory_demo/pull/6) | Reconciliation spec | 0 |
| [#7](https://github.com/aaronpan811127/migration_factory_demo/pull/7) | Framework | 0 |
| [#8](https://github.com/aaronpan811127/migration_factory_demo/pull/8) | Talend baseline | 0 |
| [#9](https://github.com/aaronpan811127/migration_factory_demo/pull/9) | Wave 1 cutover (merge `4e6a017`, tag `factory/20261215-2148/wave-1-frozen`) | 0 |
| [#10](https://github.com/aaronpan811127/migration_factory_demo/pull/10) | Wave 2 cutover (merge `36dac5a`, tag `factory/20261215-2148/wave-2-frozen`) | 0 |

## Waves

| | Wave 1 (hybrid) | Wave 2 (final) |
|---|---|---|
| Jobs | STG_load_customers, STG_load_products, STG_load_orders, STG_load_order_items, INT_order_lines | INT_customer_orders, MART_daily_sales, MART_customer_ltv, RPT_exec_summary |
| Session | 3716172900391798 | 3716172900393450 |
| Branch | `factory/20261215-2148/wave-1` | `factory/20261215-2148/wave-2` |
| Conversion | attempt 1, 0 self-check errors | attempt 1, 0 self-check errors |
| Validation | attempt 1 PASS: 5 tables L0-L4 | attempt 1 PASS: 9 tables L0-L4, L5 on 3 MART/RPT tables; wave 1 unchanged |
| Self-correction | none (1 of 3 attempts used) | none (1 of 3 attempts used) |
| Review | approved by the user | approved by the user |
| Cutover | `factory-20261215-2148-wave1` replaces 5 tRunJobs in `master_nightly`; Talend keeps the schedule | `factory-20261215-2148-wave2` (9 tasks) replaces wave 1's job; owns the schedule (PAUSED); Talend trigger disabled |
| Run | run 5003 SUCCESS, 0.28 s; injected fault on STG_load_orders recovered on retry 2; wave 2 jobs ran in Talend afterwards | run 5004 SUCCESS, 0.25 s; injected fault on MART_customer_ltv recovered on retry 2 |
| End-to-end parity | 9/9 tables reconcile | 9/9 tables reconcile |
| Frozen converter sha256 | `0bbbd697c5eb77ce7f79d251b3172d2b1d65b212deffefbafc20d67cb4482b5d` | same (unchanged) |

Baseline row counts: STG_CUSTOMERS 200, STG_PRODUCTS 30, STG_ORDERS 704, STG_ORDER_ITEMS 2639, INT_ORDER_LINES 1230,
INT_CUSTOMER_ORDERS 194, MART_DAILY_SALES 719, MART_CUSTOMER_LTV 194, RPT_EXEC_SUMMARY 7. Talend was repeatable, so no table is L2-only.

`git diff factory/20261215-2148/wave-1-frozen factory/20261215-2148/wave-2-frozen -- databricks/frozen/` only adds
`databricks/frozen/wave2/` (7 files: convert.py, 4 SQL files, tasks.json, MANIFEST.json; 367 lines). `databricks/frozen/wave1/` is unchanged.

## Converter changes, backports, escalations, overrides

- Converter changes: **none**. Both waves ran the base converter (`tools/convert.py`) unchanged, so there are no backport candidates or recurring signatures.
- Escalations: none. Recon overrides: none.
- Waves cut over without a recorded review: none (`[waveN][review] approved` precedes every `[waveN][execute]` commit). Unmerged wave branches: none.
- Framework fix made before the run (PR #7): the job simulator ran a frozen wave's SQL instead of the working copy, so revisions after a freeze would have gone untested. It now runs the working copy for the wave under work. A negative test confirmed the fix (a doubled INSERT gives `L1_count_multiple`).
- Simulation artefacts: each wave sandbox started with an empty simulated job registry, so both jobs got ID 1001 and wave 2's `retired_job_id` is null. On real Databricks the wave 2 deploy must delete `factory-20261215-2148-wave1`.

## Must fix before go-live

1. **Fixed date default:** `load_start_date` defaults to `2024-01-01` (job parameter used by `STG_load_orders`). Change it to `{{job.trigger.time.iso_date}}` (or the intended incremental window) before the schedule is unpaused.
2. **GRANT moved to IaC:** `GRANT SELECT ON TABLE RPT_EXEC_SUMMARY TO ROLE ANALYST` was removed from task SQL (`grants_moved_to_iac`). Apply it with Terraform or schemachange.
3. **tJava audit:** `MART_daily_sales` now logs its audit line with `--audit`. If the Talend audit fed a downstream system, wire that system to the task logs or system tables.
4. **`vip_threshold`** (default 2000) is a job parameter; confirm the production value.
5. **Real mode:** the framework's `--mode real` isn't built (this run was simulated). `databricks/src/run_snowflake_sql.py` is the deployable task code.

## Jobs staying on Talend

- `LEGACY_cleanup_tmp` (orphan, not run by `master_nightly`; writes `TMP_LEGACY_ORDERS`): owner review, then decommission or migrate.

## Decommission checklist (after go-live parity holds)

- [ ] Disable the `master_nightly` trigger in Talend Management Console (done in the hybrid master, `talend_project/hybrid/master_nightly_wave2.json`)
- [ ] Watch at least 5 nightly Databricks runs with reconciliation passing, then archive the 9 SQL jobs and 3 orchestrators
- [ ] Remove Talend's Snowflake service credentials once no Talend job uses them
- [ ] Decide on `LEGACY_cleanup_tmp`

## Go-live steps

1. Create the Databricks secret scope `snowflake` with keys `account, user, password, role, warehouse, database, schema`.
2. Upload `databricks/src/` to `/Workspace/Shared/talend_migration/src/` and each `databricks/frozen/waveN/sql/` to `/Workspace/Shared/talend_migration/waveN/sql/`, or package them as a Databricks Asset Bundle.
3. `databricks jobs create --json @databricks/jobs/wave2.json` (the cumulative job; wave 1's job is superseded).
4. Fix the items above, then dry-run on Snowflake zero-copy clones: clone the source database, run the job against it, run the same Talend SQL on a second clone, and reconcile with `tools/reconcile.py` using `out/recon/recon_spec.json`.
5. Unpause the schedule (`0 0 2 * * ?` America/New_York) and disable the Talend trigger in the same change window.
