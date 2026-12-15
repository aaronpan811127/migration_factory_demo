# migration_factory_demo

Simulated Talend → Databricks Workflows migration factory (Snowflake stays the warehouse).

Each workflow run works on its own branches (`factory/<run>/base`, `factory/<run>/wave-N`) and delivers its results as a pull request to `main`.
