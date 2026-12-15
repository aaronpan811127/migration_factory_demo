# Talend → Databricks Workflows migration: cutover report (run `20261215-0454`)

> **SIMULATION.** SQLite stood in for Snowflake (`tools/sfsim.py`), and a local runner stood in for
> the Databricks Jobs API (`tools/dbx_sim.py`). No real Databricks or Snowflake resources were created
> or changed. Snowflake stays the warehouse; only the orchestration moves from Talend to Databricks
> Workflows.

## Outcome

All 9 SQL jobs of `MASTER_NIGHTLY` were migrated in 3 dependency-ordered waves. Every wave passed
reconciliation on its first attempt, had a human-approved review, and was cut over, frozen and
merged. After the final wave, the Databricks job `talend_migration_wave3` owns the nightly schedule
(`0 30 2 * * ?`, Europe/Amsterdam), and the Talend `MASTER_NIGHTLY` trigger is disabled. End-to-end
reconciliation against the Talend baseline passed for **9/9 tables** after every cutover.

## Inputs and what was reused

- Repo: `aaronpan811127/migration_factory_demo`; `main` @ `9baf54a` contained only a README.
- No Talend export, no `tools/`, no `databricks/src/` and no `.claude/skills/{discovery,wave-migration,reconciliation}` were
  present. **Every step fell back to the workflow's step Details**: a synthetic estate (`tools/gen_estate.py`,
  fixed seed) and framework scripts built in this run.
- Estate: 10 SQL jobs + 2 tRunJob orchestrators (`ORCH_STAGING`, `MASTER_NIGHTLY`). 9 are migrated;
  `LEGACY_CLEANUP` is an orphan (not reachable from any schedule) and was not migrated.

## Waves

| Wave | Jobs | Cutover | Validation | Review | Run | E2E parity | Session | Branch / merge |
|---|---|---|---|---|---|---|---|---|
| 1 | STG_CUSTOMERS, STG_PRODUCTS, STG_ORDERS, STG_ORDER_ITEMS | hybrid | attempt 1, 0 failing, static 22/22, L0–L4 pass | approved (Inbox) | SUCCESS 0.785 s, STG_ORDERS retried 1× (injected fault) | 9/9 | `3716172900384566` | `factory/20261215-0454/wave-1` → `5fe010c`, tag `wave-1-frozen` |
| 2 | INT_ORDER_LINES, INT_CUSTOMER_ORDERS | hybrid | attempt 1, 0 failing, static 32/32, L0–L5 pass | approved (Inbox) | SUCCESS 0.962 s, INT_ORDER_LINES retried 1× (injected fault) | 9/9 | `3716172900384585` | `factory/20261215-0454/wave-2` → `0cc6ea4`, tag `wave-2-frozen` |
| 3 (final) | MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY | final (schedule moved, Talend trigger off) | attempt 1, 0 failing, static 48/48, L0–L5 pass | approved (Inbox) | SUCCESS 0.881 s, MART_DAILY_SALES retried 1× (injected fault) | 9/9 | `3716172900384590` | `factory/20261215-0454/wave-3` → `a230064`, tag `wave-3-frozen` |

Hybrid masters: `talend_project/hybrid/MASTER_NIGHTLY_wave{1,2,3}.json`. After wave 1 Talend still ran
INT/MART/RPT; after wave 2, MART/RPT; after wave 3, nothing. **Jobs staying on Talend: none**
(`LEGACY_CLEANUP` is out of scope; see the decommission checklist).

All three waves recorded a review before their execute commit; no wave was cut over without review.
No wave branch is left unmerged.

## Self-correction

| Wave | Attempts | Failing after each | Signatures hit | Fixed automatically / by feedback / escalated |
|---|---|---|---|---|
| 1 | 1 | 0 | none | 0 / 0 / 0 |
| 2 | 1 | 0 | none | 0 / 0 / 0 |
| 3 | 1 | 0 | none | 0 / 0 / 0 |

No signature recurred across waves, so nothing needs backporting to the base converter. A negative test
during framework build (an INSERT run twice on `INT_CUSTOMER_ORDERS`) was correctly diagnosed as
`L1_count_multiple` → *converter dependency mapping*, which confirms the playbook routing.

## Converter

- Converter sha256 (from each `MANIFEST.json`): wave 1 `2e5c10fdbfbeb6cd…`, wave 2 `2e5c10fdbfbeb6cd…`,
  wave 3 `2e5c10fdbfbeb6cd…`. The base `tools/convert.py` was used unchanged throughout.
- Converter changes: none (`out/conversion/converter_changes.md` was never needed). Backport candidates: none.
- `git diff factory/20261215-0454/wave-1-frozen factory/20261215-0454/wave-2-frozen -- databricks/frozen/`:
  5 files added (wave 2 only; wave 1 untouched). wave-2 → wave-3: 6 files added (wave 3 only).
- Tolerance overrides: none.

## Conversion mapping

| Talend | Databricks Workflows |
|---|---|
| Job with `tSnowflakeConnection` / `tSnowflakeRow` / `tSnowflakeClose` | one task: `spark_python_task` → `/Workspace/Shared/talend_migration/src/run_snowflake_sql.py --sql-file …/sql/<job>.sql`, `snowflake-connector-python`, secret scope `snowflake`, single-node job cluster, `max_retries: 1`, on-failure email |
| `tSnowflakeRow.QUERY` (Java string) | statements in `sql/<job>.sql`, comments stripped before splitting on `;` |
| `${context.x}` in SQL | `{{x}}` in SQL + `--param x={{job.parameters.x}}`; job parameter `x` with the Talend default |
| tRunJob sequence / data lineage | task `depends_on` from table lineage (parallel where independent) |
| tJava audit print | runner `--audit` (prints `AUDIT job=… load_date=… rows=…`) |
| Quartz trigger on `MASTER_NIGHTLY` | `schedule.quartz_cron_expression` + `timezone_id` on the final wave's job only |
| Inline `GRANT` | kept in SQL (no-op in the sim); move to IaC |

## Reconciliation approach

See `out/recon/recon_approach.md` and `out/recon/recon_spec.json`. In short: L0 structure, L1 volume,
L2 column profile, L3 sorted-row sha256 with key-level diff, L4 idempotency on a rerun, and L5
conservation rules (MART units/revenue vs INT lines, RPT orders vs MART, INT lines ≤ STG items). Keys
come from declared unique columns or GROUP BY. Floats use relative 1e-9; row order is ignored. Each
wave reconciled its own tables plus all earlier waves' (which had to be unchanged); the cutover
reconciled every table end to end.

## Go-live call-outs

- **Fixed date default:** job parameter `load_date` defaults to `2026-12-01` (from the Talend context),
  used by `STG_ORDERS` (filter) and `RPT_EXEC_SUMMARY` (`report_date`). Change it to
  `{{job.trigger.time.iso_date}}` before go-live, or every scheduled run reprocesses 2026-12-01.
- **GRANT:** `GRANT SELECT ON TABLE MART_DAILY_SALES TO ROLE ANALYST` runs inside the job. Move it to
  IaC (Terraform `snowflake_grant_privileges_to_account_role`) and remove it from the SQL.
- **tJava audit:** replaced by the runner's `--audit` log line. If downstream monitoring parsed the Talend
  log, point it at the Databricks task output instead.
- Simulated job/run IDs restart in each wave's sandbox (each restored the previous wave's job from the
  repo before retiring it). Real workspace IDs come from the Jobs API.

## Real go-live steps

1. Create the secret scope `snowflake` with keys `account`, `user`, `password` (or key-pair), `warehouse`,
   `database`, `schema`, `role`.
2. Upload `databricks/src/run_snowflake_sql.py` and every `databricks/frozen/wave*/sql/*.sql` to
   `/Workspace/Shared/talend_migration/{src,sql}/`, or package them as a Databricks Asset Bundle.
3. Per wave, in order: `databricks jobs create --json @databricks/jobs/waveN.json`. Point the Talend
   master at `run-now` for hybrid waves, as in `talend_project/hybrid/MASTER_NIGHTLY_waveN.json`.
   Delete the previous wave's job after each cutover.
4. Before each cutover, reconcile with the same spec on Snowflake zero-copy clones
   (`CREATE DATABASE … CLONE …`): baseline from a Talend run, candidate from the Databricks job.
5. Final wave: confirm the schedule on `talend_migration_wave3` and its on-failure email, then disable
   the `MASTER_NIGHTLY` trigger in Talend Management Console.

## Decommission checklist

- [ ] Disable the `MASTER_NIGHTLY` schedule in Talend (done in the simulation; do it for real at go-live)
- [ ] Archive Talend jobs `STG_*`, `INT_*`, `MART_*`, `RPT_EXEC_SUMMARY`, `ORCH_STAGING`, `MASTER_NIGHTLY`
- [ ] Decide on the orphan `LEGACY_CLEANUP` (writes `TMP_LEGACY_EXPORT`; not scheduled): retire or migrate
- [ ] Revoke Talend's Snowflake service user after a few clean Databricks runs
- [ ] Move the GRANT to IaC; switch `load_date` to the trigger date
- [ ] Remove the hybrid run-now wiring from Talend

## Files

`out/discovery/` (inventory, report), `out/waves/` (wave plan), `out/recon/` (spec, approach, per-wave
rebuild/attempt/e2e reports), `out/baseline/`, `out/validation/`, `out/review/`, `out/runs/` (run
records, monitor logs, workspace snapshots), `databricks/jobs/wave{1,2,3}.json`, `databricks/frozen/`.
