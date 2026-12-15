# Wave 1 review

Decision: approved

Reviewer feedback: "Approve cutover" (selected in Inbox, 2026-12-15). No further comments.

## Summary
- Jobs: STG_CUSTOMERS, STG_PRODUCTS, STG_ORDERS, STG_ORDER_ITEMS (hybrid cutover: Talend MASTER_NIGHTLY → Databricks run-now `talend_migration_wave1`, then Talend INT/MART/RPT tRunJobs).
- Reconciliation: all 4 tables L0–L4 pass (attempt 1, `out/recon/wave1_attempt1.json`); static checks 22/22.
- Attempts: convert 1 (16/16 self-checks ok), validate 1 (PASS, 0 failing).
- Converter diff: none. Base converter used unchanged.
- Escalated failures: none.
- Risk: STG_ORDERS `${context.load_date}` → job parameter `load_date`, fixed default `2026-12-01`; switch to `{{job.trigger.time.iso_date}}` at go-live.
- Backport candidates: none.
- Diff: https://github.com/aaronpan811127/migration_factory_demo/compare/factory/20261215-0454/base...factory/20261215-0454/wave-1
