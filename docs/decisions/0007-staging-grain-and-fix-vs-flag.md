# 0007: Staging keeps every version, and fixes only what is safe to fix

**Status:** accepted · **Date:** 20/12/2026

## Context

Bronze holds change events: a record appears once for every day it changed, and in `--dirty` mode it can also appear duplicated, mis-cased, missing a foreign key, or later than a newer version of itself. The silver layer has to turn that into something models can trust, and I had two choices to make.

1. **Grain of the staging models.** Should `stg_` models be the current state (one row per key), or the full history (one row per key per version)?
2. **What staging does with bad data.** Should it repair problems, or surface them?

## Options

**Grain**

- *Current state only.* Simple to join, but it throws away the history that `fct_opportunity_stage_history` and quote revisions need. I'd have to read bronze twice.
- *Every version, with an `is_latest` flag.* One model serves both needs. Current-state consumers filter on `is_latest`.

**Bad data**

- *Fix everything*, for example by dropping rows with null foreign keys or guessing the missing key. Builds stay green, but the problems disappear without anyone noticing.
- *Flag everything*, leaving staging as a pure rename and cast. Every duplicate and casing variant leaks downstream.
- *Fix what's unambiguous, flag the rest.*

## Decision

- **Grain:** one row per key per `modified_at`, with `is_latest` set by ordering on `modified_at DESC, _loaded_at DESC`. Ordering by the source's own modified timestamp rather than `load_date` is what makes late-arriving rows harmless. An older version that lands late never becomes "latest".
- **Fix:**
  - exact duplicates, deduped on key and `modified_at`
  - inconsistent casing, mapped to canonical values with `accepted_values` tests to prove it worked
  - out-of-order arrival, handled by the ordering above.
- **Flag:** null foreign keys. There's no safe way to invent the missing account or product, so `not_null` and `relationships` tests on the latest rows fail the build.

The dirty dataset proves this works: `dbt build` on clean data passes, and on dirty data it fails *only* on the null-key tests.

## Consequences

- Downstream models get one consistent shape. The SCD2 snapshots in milestone 4 select `WHERE is_latest`, and history models use all versions.
- A failing build on dirty data is the expected, tested outcome, not a bug. In production I'd route those rows to a quarantine table and alert on them, rather than block the whole load. That's a later improvement worth noting.
- Staging views read every Parquet file on each query. That's fine at this size. At scale I'd make staging incremental.
