# migration_factory_demo

Simulated Talend → Databricks Workflows migration factory (Snowflake stays the warehouse).

Each workflow run works on its own branches (`factory/<run>/base`, `factory/<run>/wave-N`) and delivers its results as a pull request to `main`.

## Repo structure

```
.claude/skills/    discovery, wave-migration, reconciliation
talend_project/    export; hybrid/ masters
tools/             converter, simulators
databricks/        src/ runner, jobs/waveN.json
databricks/frozen/ waveN/ (never edited)
waves/waveN/       working converter, SQL
sim/seed/          seed CSVs (*.db ignored)
out/               stage outputs and report
```

## Branches

- `factory/<run>/base`: the run's base branch, created from `main`; verified waves are merged here.
- `factory/<run>/wave-N`: one branch per wave, worked on in its own sandbox session; tagged `factory/<run>/wave-N-frozen` once merged.
- `main` is never pushed to by a run; each run ends with a PR from its base branch.

Local simulation: SQLite stands in for Snowflake, and a local runner stands in for the Databricks Jobs API.
