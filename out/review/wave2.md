# Wave 2 review — run 20261215-0454

Decision: approved

Feedback: none (reviewer chose "Approve cutover" in the Inbox).

## Summary
- Jobs: INT_ORDER_LINES, INT_CUSTOMER_ORDERS (+4 frozen wave 1 tasks merged unchanged)
- Attempts: 1 of 3 (convert self-checks 8/8, validate static 32/32, 0 failing)
- Reconciliation:

| Table | Wave | L0 | L1 | L2 | L3 | L4 | L5 |
|---|---|---|---|---|---|---|---|
| STG_CUSTOMERS | 1 (frozen) | pass | pass | pass | pass | pass | – |
| STG_PRODUCTS | 1 (frozen) | pass | pass | pass | pass | pass | – |
| STG_ORDERS | 1 (frozen) | pass | pass | pass | pass | pass | – |
| STG_ORDER_ITEMS | 1 (frozen) | pass | pass | pass | pass | pass | – |
| INT_ORDER_LINES | 2 | pass | pass | pass | pass | pass | pass |
| INT_CUSTOMER_ORDERS | 2 | pass | pass | pass | pass | pass | – |

- Converter diff vs frozen wave 1: none
- Escalated failures: none
- Backport candidates: none
- Risks: MART/RPT L5 rules only checked end to end; execute injects one transient fault; cutover retires the wave 1 job in MASTER_NIGHTLY.
- Diff: https://github.com/aaronpan811127/migration_factory_demo/compare/factory/20261215-0454/base...factory/20261215-0454/wave-2
