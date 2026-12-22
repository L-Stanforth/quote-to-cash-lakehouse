# 0013: Publish the warehouse only when the build passes

**Status:** accepted · **Date:** 22/12/2026

## Context

dbt used to build straight into the warehouse the dashboard reads. If a test failed, the run went red, but the tables rebuilt before the failure stayed visible (a known gap in [ADR 0010](0010-dagster-orchestration.md)). The dashboard was also locked out while a build was writing ([ADR 0011](0011-dashboard-metrics.md)).

The pattern that fixes this is **write-audit-publish**: build somewhere private, test it there, and only then let readers see it.

## Options

1. **Build into a second set of schemas, then swap them.** This is how I'd do it on a shared warehouse. In dbt it means extra targets and a swap step, and the snapshots need separate handling because they hold history that can't be rebuilt from one run.
2. **Build into a copy of the DuckDB file, then rename it over the live one.** The warehouse is a single file of about 5 MB, so a copy takes milliseconds and a rename is atomic. The models don't change at all.

## Decision

Option 2, in `src/q2c/orchestration/publish.py`. Both `q2c-backfill` and Dagster use it:

- **Write.** Copy the live file to `build/` beside it and point `Q2C_WAREHOUSE_PATH` at the copy.
- **Audit.** Run the normal `dbt build`, with every test, against the copy.
- **Publish.** If everything passed, rename the copy over the live file. If not, live is untouched.

Four details matter:

- **The snapshots are in the copy too.** A failed build adds nothing to the live SCD2 history, so the same days can simply be run again.
- **Dagster only marks a day as processed once it's published.** The ordering guard trusts that mark. If a failed build still marked its day, the next night would snapshot over a day the live history never got. So I hold back the materialisation events until the publish succeeds. Test results are reported either way.
- **Only complete, tested builds.** Dagster lets you materialise one model or switch the checks off, and either would publish something untested. The dbt asset refuses to run unless every model and check is selected.
- **One writer at a time.** Separate copies would sidestep DuckDB's own lock, so two builds could each publish and lose the other's history. The build holds a small lock database open, so a second one is refused. It also holds a read-only connection to the live file, so nothing else can write to it and be overwritten by the swap. Readers aren't affected.

## Consequences

- The dashboard shows the last good build, during a run and after a failed one.
- `--fresh` no longer deletes anything up front. The old warehouse stays until its replacement passes.
- **A failed data test now stops the following nights too,** until it's fixed and the missing days are backfilled as one range. Before, only a failed snapshot did. That's stricter, but the alternative is a gap in the history.
- The rejected build is kept in `build/` for debugging, and the next build replaces it.
- In Dagster, assets turn green together when the build is published, not one by one as they finish.
- I can no longer rebuild a single model from the Dagster UI. Running dbt directly still does that, straight into the live file, which is handy for development.
- Copying the whole file stops being cheap as the warehouse grows. On Fabric or Databricks I'd use a table clone or option 1.
