# migration_factory_demo

Simulated Talend → Databricks Workflows migration factory. Snowflake stays the warehouse.

## Layout

| Path | Contents |
|---|---|
| `talend_project/` | Talend project export (`process/*.item`, `schedules.csv`), plus `hybrid/` rewritten masters |
| `tools/` | Factory scripts: estate generator, discovery, wave planner, converter, simulators, reconciler |
| `sim/` | Local SQLite Snowflake stand-in (`*.db` git-ignored); `seed/` CSV samples |
| `databricks/src/` | Task runner code deployed to the workspace |
| `databricks/jobs/` | Generated Jobs JSON per wave |
| `databricks/frozen/waveN/` | Frozen converter, SQL and tasks per completed wave (`MANIFEST.json`) |
| `waves/waveN/` | Working copy of each wave's converter and output |
| `out/` | discovery, waves, recon, baseline, validation, review, runs, status, conversion artifacts, final report |

## Branches

- `main`: merged results only (via PR).
- `factory/<run>/<step>`: one branch per pre-wave step, merged by PR.
- `factory/<run>/wave-N`: per-wave work done by the wave session; tag `factory/<run>/wave-N-frozen` marks its merge commit.
