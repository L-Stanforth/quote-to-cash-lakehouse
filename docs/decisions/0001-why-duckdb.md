# 0001: DuckDB as the local warehouse

**Status:** accepted · **Date:** 20/12/2026

## Context

I need a warehouse to run the silver and gold layers of the lakehouse. The project runs on my laptop (Apple Silicon), has to run in GitHub Actions on every push, and should be able to move to Azure later without rewriting the models.

## Options

1. **DuckDB**: in-process, zero setup, reads Parquet natively, well supported by `dbt-duckdb`.
2. **SQL Server / Azure SQL Edge in Docker**: closer to my day job (T-SQL), but needs Docker and has no native Parquet reading. Azure SQL Edge has also been retired.
3. **Azure SQL / Fabric from day one**: realistic, but costs money, needs credentials in CI, and slows the feedback loop.
4. **Postgres in Docker**: mature, but still a server to run, and no native lakehouse-style Parquet reading.

## Decision

DuckDB, stored in `data/warehouse.duckdb`, reading bronze Parquet directly.

## Consequences

- CI can build the entire warehouse from scratch in seconds, with no secrets.
- Bronze stays as open-format Parquet files, the same pattern as a lake on ADLS. dbt sources point at file paths, so moving to Azure is mostly a change of path and adapter config.
- SQL is DuckDB dialect, not T-SQL. I keep my usual style (uppercase keywords, CTEs, explicit columns) so the models are easy to port.
- DuckDB is single-writer, so Dagster must not run two dbt jobs against the same file at once. That's fine for one daily pipeline.
