# Wave 3 (final) review

Decision: approved

Feedback: user selected "Approve cutover" in the Inbox (no further comments).

## Summary
- Jobs: MART_DAILY_SALES, MART_CUSTOMER_LTV, RPT_EXEC_SUMMARY (RPT depends on both MARTs).
- Attempts: 1 of 3. Convert self-checks 13/13, validate static 48/48. Both isolated runs SUCCESS.
- Reconciliation: all 9 tables pass L0–L4. L5 conservation passes for INT_ORDER_LINES, MART_DAILY_SALES and RPT_EXEC_SUMMARY. Wave 1/2 frozen tables and tasks are unchanged.
- Converter diff vs frozen wave 2: none. Escalated failures: none. Backport candidates: none.
- Risks:
  1. Inline GRANT in MART_DAILY_SALES: kept, a no-op in the sim (risk_grant_kept pass). Move it to IaC at go-live.
  2. tJava audit in RPT_EXEC_SUMMARY: mapped to runner `--audit` (risk_tjava_audit pass).
  3. `${context.load_date}` in RPT_EXEC_SUMMARY: becomes job parameter load_date, which fills report_date. The default 2026-12-01 should become `{{job.trigger.time.iso_date}}` at go-live.
- Cutover: talend_migration_wave3 (waves 1..3) takes Quartz `0 30 2 * * ?` Europe/Amsterdam. The wave 2 job is retired and the Talend MASTER_NIGHTLY trigger is disabled.
- Diff: https://github.com/aaronpan811127/migration_factory_demo/compare/factory/20261215-0454/base...factory/20261215-0454/wave-3
