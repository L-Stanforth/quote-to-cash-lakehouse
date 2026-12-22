# 0010: Orchestrate with Dagster daily-partitioned assets

**Status:** accepted · **Date:** 20/12/2026

## Context

The pipeline has a strict daily rhythm: generate a day's bronze batch, snapshot it, then build and test the warehouse as at that day (ADR 0002). I needed something to run that every night, backfill history when asked, show lineage from bronze to marts, and make test failures visible. It also had to run on my laptop with no extra infrastructure.

## Options

1. **Cron plus `q2c-backfill`.** Already works, with nothing to install. But there's no UI, no run history, no lineage, and nothing to stop two runs overlapping.
2. **Airflow.** The industry default, but task-centric: it knows "run this script", not "this table now exists for this day". It also needs a scheduler, a metadata database and webserver processes.
3. **Dagster with software-defined assets.** Asset-centric: each bronze table, dbt model and snapshot is an asset with partitions, lineage and checks. `dagster-dbt` turns the dbt project into assets and dbt tests into asset checks with no hand-written glue.

## Decision

Dagster (option 3), with:

- **Daily partitions** starting 2025-01-01. A partition key is the `as_of_date` passed to the generator (`write_from`) and to dbt (`--vars`).
- **Bronze keys that match the dbt sources** (`crm/account`, and so on), so Dagster draws one lineage graph from generator to marts.
- **`BackfillPolicy.single_run()`** on both asset definitions. A year's backfill is one run over a partition range rather than 365 runs. Inside that run, I replay the snapshots for every day but the last in a subprocess (`q2c-backfill --skip-final-build`, which parses dbt once and takes about 0.7s a day). Then I run one full `dbt build` through dagster-dbt as at the last day, so every model and test reports back as an asset materialisation or check.
- **A `duckdb_warehouse` concurrency pool, limited to 1** in `dagster_home/dagster.yaml`. DuckDB allows one writer process, so a scheduled run and a manual backfill must queue rather than collide. The replay runs as a subprocess for the same reason: its DuckDB connection is closed before dagster-dbt opens the file.
- **A 02:00 UTC schedule** for the previous day's partition. It ships switched off, because snapshots must run in date order and history should be backfilled first.

## Consequences

- One code path. Dagster, CI (`q2c-backfill`) and ad-hoc runs all use the same `snapshot_day` and generator functions.
- dbt test failures fail the Dagster run and show up as failed asset checks on the exact model.
- **Snapshots must run in date order, and the code enforces it.** Before building, the dbt asset checks that the day before its first day has already been materialised (using the snapshot asset's partitions in the Dagster instance). If it hasn't, the run fails straight away with a message saying which day is missing, rather than quietly leaving a permanent hole in the SCD2 history. So if a nightly run fails, the next night fails too, until I backfill the gap as one range. I chose failing loudly over automatic catch-up because it keeps each run's scope obvious. The end-to-end test checks the refusal.
- **A failing dbt test leaves that day's rebuilt tables in place.** The dbt build runs in place, so a failed test fails the run but the marts it rebuilt stay visible to the dashboard. The production fix is write-audit-publish: build into a staging schema, test, then swap. It's the next improvement I'd make.
- Partitions are open-ended, so they extend to today. Running beyond the end of `dim_date`'s spine (`date_spine_end`) would fail the date relationship tests, which is the right failure, but the var must move forward over time.
- Dagster brings real dependencies (`dagster`, `dagster-dbt`, and the webserver as a dev dependency). That's the price of a UI, lineage and run history, and it's the skill I wanted to show.

## Addendum (22/12/2026)

The snapshot replay no longer needs its own process, because the runner now closes its DuckDB connection after each dbt command. The `--skip-final-build` flag that supported it is gone. A failing dbt test no longer leaves rebuilt tables in place, and a day only counts as processed once its build has passed and been published. See [ADR 0013](0013-write-audit-publish.md).
