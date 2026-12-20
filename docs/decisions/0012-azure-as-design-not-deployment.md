# 0012: Keep the project at zero cost, with Azure as a documented design

**Status:** accepted · **Date:** 20/12/2026

## Context

The last milestone on my plan was deploying the pipeline to Azure: bronze on ADLS Gen2, the warehouse on Microsoft Fabric or Databricks, secrets in Key Vault, and the infrastructure written as code in Terraform or Bicep. That's close to the stack I use at work, so it would have been a good thing to show.

But it isn't free. Storage, compute and Key Vault are billed by use. Fabric needs a paid capacity licence once a trial ends, and Databricks charges for every cluster it runs. Free accounts and trials are time-limited, so a deployed demo would either start costing money or stop working. This is a personal portfolio project, and I want it to cost nothing to build, run or keep online.

## Options

1. **Deploy to Azure and tear it down after.** It shows a real deployment, but it costs money while it runs, and there'd be nothing left to look at afterwards.
2. **Deploy on free tiers and trials only.** It's free at first, but it expires, and Fabric and Databricks are the parts worth showing, which are the paid ones.
3. **Keep everything local and document the Azure design.** It costs nothing and still runs end to end on any laptop and in CI. The cloud mapping is written down, but not proven by a deployment.

## Decision

Option 3. The project runs entirely on open-source tools on a laptop, and CI runs on GitHub Actions, which is free for public repositories. The Azure version is a written design in [architecture.md](../architecture.md#from-laptop-to-cloud), and it states plainly that it wasn't built and why.

I've kept the code ready for it, so the design is more than a diagram:

- Every path comes from an environment variable (`Q2C_BRONZE_PATH`, `Q2C_WAREHOUSE_PATH`), not from code. Pointing them at cloud storage is configuration.
- Bronze is open-format Parquet in a Hive layout, the same layout a lake on ADLS Gen2 uses ([ADR 0001](0001-why-duckdb.md)).
- The dbt models are mostly plain SQL, so moving to Fabric or Databricks is largely a change of adapter and profile.
- There are no secrets anywhere in the project, so there's nothing to move into Key Vault except the cloud credentials a deployment would add.

## Consequences

- The project costs nothing, and anyone can clone and run it without an Azure account.
- The cloud design is unproven. I haven't measured run times, costs or permissions on Azure. Some SQL is DuckDB-specific and would need rewriting: the `read_parquet` sources, `date_diff`, `strftime` and `try_cast`, and the `QUALIFY` clauses, mostly in staging, that pick one row per key. Databricks supports `QUALIFY`; Fabric's T-SQL doesn't, so those would become `ROW_NUMBER()` CTEs.
- There's no infrastructure as code in the repo. If I deploy this later, the first steps are writing the storage, identity and compute in Terraform or Bicep, then switching the dbt profile.
