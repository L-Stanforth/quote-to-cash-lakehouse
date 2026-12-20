# 0002: Build SCD2 history by snapshotting once per daily partition

**Status:** accepted · **Date:** 20/12/2026

## Context

`dim_product` and `dim_price` need SCD Type 2 history (`valid_from`, `valid_to`, `is_current`) so facts can join to the product name and price that were valid on the transaction date.

dbt snapshots record the state of a source **at the moment the snapshot runs**. Bronze is append-only and holds every change, but if I load a year of bronze and snapshot once, the snapshot only sees the latest version of each row. Every price change and rename in between is lost.

## Options

1. **Snapshot once over all bronze.** Simple, but loses intermediate history. Not acceptable.
2. **Hand-rolled SCD2 model** using window functions (`LEAD(modified_at)`) over all bronze versions. Rebuilds full history in a single run, but doesn't use dbt snapshots and duplicates logic that dbt already provides.
3. **Run the pipeline per day.** Staging models read bronze only up to an `as_of_date` variable, and the snapshot runs once per day. A backfill replays days in order.

## Decision

Option 3. Every source row carries its system's last-modified timestamp (`modifiedon` in CRM, `updatedAt` in CPQ), which staging standardises to `modified_at`. Staging models filter bronze to `load_date <= var('as_of_date')`, and Dagster runs the pipeline as **daily partitions**. Snapshots use the `timestamp` strategy on `modified_at`, so `valid_from` reflects when the change happened in the source, not when my pipeline ran.

## Consequences

- History is built the same way a production pipeline would build it: one load per day.
- A full backfill is 365 sequential runs, which is slower than one big run. DuckDB is fast enough that this is fine locally, and CI only needs a few days.
- Partitions must run in order. A late re-run of an old day can't rewrite snapshot history, so the generator handles late-arriving rows by landing them in a later `load_date`.
- Option 2 is still useful as a test: a window-function rebuild of SCD2 from bronze should match the snapshot output.
