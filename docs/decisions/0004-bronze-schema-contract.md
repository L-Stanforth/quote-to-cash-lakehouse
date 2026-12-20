# 0004: A schema contract for bronze, with source-style naming

**Status:** accepted · **Date:** 20/12/2026

## Context

Bronze is raw and append-only, but the generator, the dbt sources and the tests all need to agree on what "raw" looks like. If the generator renames a column, I want a failing test, not a dbt model that quietly returns nulls.

I also want bronze to look like real extracts, so the silver layer has genuine standardising to do.

## Options

1. Let the generator write whatever it produces, and discover the schema downstream.
2. Define the contract in dbt only (source YAML).
3. Define the contract in Python (`q2c.ingest.schemas`) as exact Arrow schemas, and enforce it on every write.

## Decision

Option 3. `write_partition` rejects missing or unexpected columns and only allows safe casts. It also adds the `_loaded_at` and `_batch_id` metadata columns, so lineage is consistent across tables. The dbt source definitions will mirror these schemas.

The two sources keep their own conventions on purpose:

| | CRM (Dynamics-style) | CPQ (DealHub-style) |
|---|---|---|
| Column names | lowercase (`accountid`, `modifiedon`) | camelCase (`quoteId`, `updatedAt`) |
| Timestamps | native UTC timestamp | ISO 8601 strings |
| Money | `decimal(19,4)` | float (as from a JSON API) |
| Status codes | integer `statecode` | text `status` |

## Consequences

- Contract breaks fail fast at write time, in a unit test, rather than in the warehouse.
- Staging models (`stg_crm__*`, `stg_cpq__*`) own renaming to snake_case, casting strings to timestamps, and casting money to `DECIMAL`. That's exactly the silver layer's job in a medallion architecture.
- Changing a source schema means changing one Python module, plus the dbt source YAML that mirrors it.

## Addendum (20/12/2026): empty days write a schema-only file

The writer first skipped empty batches, so a table had no files until its first row existed. CPQ quotes don't start until mid-January, so a dbt build on the first fortnight failed: `read_parquet` on a glob with no matches is an error, not an empty table. That would also have broken the first daily Dagster partitions.

The writer now writes a zero-row Parquet file with the full contract schema for every table, every day. It's the equivalent of an empty nightly extract: proof the load ran and found nothing new. Readers always see the right columns, and the bronze file count is predictable (10 tables × days). The cost is a few thousand tiny files a year, which DuckDB reads without trouble. At real scale I'd compact them.
