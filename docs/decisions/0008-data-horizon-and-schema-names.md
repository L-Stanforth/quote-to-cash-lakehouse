# 0008: Use the data horizon as "today", and plain schema names

**Status:** accepted · **Date:** 20/12/2026

## Context

Two small choices came up in the silver layer that are easy to get wrong and hard to spot later.

1. Measures such as `days_open` for an open opportunity need a "today" to count to.
2. By default, dbt prefixes custom schemas with the target schema, so `+schema: staging` becomes `main_staging` in DuckDB.

## Options and decision

**"Today"**

- `CURRENT_DATE` is the obvious choice, but it makes the models non-deterministic: the same data built tomorrow gives different numbers. It also ignores `as_of_date`. A backfill of 31 March 2025 would count open deals up to December 2026.
- **Decision:** use the **data horizon**, the latest `modified_at` present in the data being built. It moves with `as_of_date`, so each daily partition sees the world as it was that day, and rebuilding gives identical results. That's an idempotency requirement from CLAUDE.md, applied to time.

**Schema names**

- Keep dbt's default `main_staging` / `main_intermediate`, or override `generate_schema_name` to use the custom schema name as is.
- **Decision:** override it, so the warehouse has plain `staging`, `intermediate` and (later) `marts` schemas. The Streamlit app and anyone querying DuckDB directly then see clean names. I'd revisit this with several developers sharing one warehouse, where the default prefix stops people overwriting each other's schemas.

## Consequences

- Open-deal ages are relative to the data, not the wall clock. The dashboard should label them "as at <horizon date>".
- The schema override is one macro in `transform/macros/generate_schema_name.sql`, and it's easy to remove when it's no longer wanted.
