# Architecture

> Stub: I'll fill this out as each milestone lands.

## Data flow

```mermaid
flowchart LR
    subgraph Sources[Synthetic sources]
        CRM[CRM<br/>account, contact, systemuser, opportunity]
        CPQ[CPQ<br/>product, price_list, price_list_item,<br/>quote, quote_line, quote_approval]
    end
    CRM --> B[(Bronze<br/>Parquet, partitioned by load_date)]
    CPQ --> B
    B --> STG[Silver: stg_ views<br/>rename, cast, dedupe, is_latest]
    STG --> INT[Silver: int_ models<br/>business logic]
    STG --> CUR[int_*__current views<br/>latest version as of the day]
    CUR --> SNAP[(Snapshots<br/>SCD2, one day at a time)]
    STG --> MART
    INT --> MART[Gold: star schema<br/>marts]
    SNAP --> MART
    MART --> DASH[Streamlit dashboard<br/>reads marts only]
```

## Layers

| Layer | Storage | Built by | Rules |
|---|---|---|---|
| Bronze | `data/bronze/<system>/<table>/load_date=YYYY-MM-DD/*.parquet` | generator | One partition per table per day, never edited by hand. A rerun replaces that day's partition, so it is idempotent. Every row carries `_loaded_at` and `_batch_id`. |
| Silver | DuckDB (`data/warehouse.duckdb`) | dbt | One `stg_` model per source table; `int_` models for joins and business rules. |
| Gold | DuckDB (`marts` schema) | dbt marts, fed by the `snapshots` schema | Star schema. `dim_product` and `dim_price` are SCD2 and read their history from the snapshots. |

## Silver layer (dbt)

Silver is the dbt project in `transform/`. It has two kinds of model: one `stg_` model per source table, which cleans and renames, and `int_` models, which hold the business logic. The column-level detail is in the [data dictionary](data_dictionary.md#silver-layer).

- **Sources are read in place.** dbt doesn't copy bronze. Each source is a DuckDB `read_parquet` over the bronze folders with `hive_partitioning`, so `load_date` is a column. The bronze root comes from `Q2C_BRONZE_PATH` (default `data/bronze`), which is how CI and the dirty dataset point at other folders.
- **The `as_of_date` variable** sets how far history is read. Staging only reads partitions with `load_date <= as_of_date`. It defaults to `9999-12-31`, so a normal run reads everything. Setting it to a past date replays the warehouse as it stood that day, the same replay idea as [ADR 0002](decisions/0002-snapshot-per-day-scd2.md).
- **Version-grain staging with `is_latest`.** Each `stg_` model keeps every version of every entity, one row per key per `modified_at`. `is_latest` marks the newest version, ordered by the source's own `modified_at` and then `_loaded_at`. Ordering by the source timestamp, not the load date, means a late-arriving older version never becomes the latest. History models read all versions, and current-state models filter on `is_latest`.
- **Fix versus flag.** Staging repairs what has one right answer: exact duplicates are dropped, casing is mapped to canonical values, and timestamps are converted to UTC. It flags what has no safe fix, such as a null foreign key, and the `not_null` and `relationships` tests fail the build. The reasoning is in [ADR 0007](decisions/0007-staging-grain-and-fix-vs-flag.md).
- **Money stays in the transaction currency** in staging. The intermediate models convert it to GBP with the exchange rate captured on the deal ([ADR 0006](decisions/0006-multi-currency-opportunities.md)), so a historical deal doesn't move when rates do.

The intermediate models and what each feeds in gold:

| Model | Grain | Feeds |
|---|---|---|
| `int_data__horizon` | One row: the latest `modified_at` in the build, used as "today" ([ADR 0008](decisions/0008-data-horizon-and-schema-names.md)) | Day counts in the opportunity models |
| `int_opportunity__current` | One row per opportunity, latest version, with GBP values and cycle or open-day counts | `fct_opportunity` |
| `int_opportunity__stage_history` | One row per opportunity per stage entered, with days in each stage | `fct_opportunity_stage_history` |
| `int_quote__summary` | One row per quote version, with line and approval roll-ups and a GBP total | Quote attributes for `int_quote_line__enriched`, and the business-rule tests. Its gold use is still to be decided in milestone 4. |
| `int_quote_line__enriched` | One row per quote line, with its quote version's attributes and a GBP net price | `fct_quote_line` |

Every model states its grain in a SQL comment, and every model has tests in its `schema.yml`.

## Processing model

The pipeline runs as **daily partitions**. Each run processes bronze up to an `as_of_date` and then takes a dbt snapshot, so a backfill replays history one day at a time. See [ADR 0002](decisions/0002-snapshot-per-day-scd2.md). `q2c-backfill` does the replay for a date range, then runs the full build and tests as at the last day.

## Gold layer (dbt marts)

The gold layer is a star schema in the `marts` schema. Its shape, and why it is one, is in [ADR 0009](decisions/0009-gold-star-schema.md). Column-level detail is in the [data dictionary](data_dictionary.md#gold-layer).

- **Point-in-time joins.** A fact joins to the dimension version that was valid when the event happened, using `valid_from <= event time < valid_to`. A quote line joins `dim_product` and `dim_price` on the time the line was created, so an old quote keeps the price it was raised at, even after a later repricing. The `assert_fct_quote_line_uses_price_valid_at_quote_time` test checks this against the list price on the line.
- **SCD2 dimensions** (`dim_product`, `dim_price`) come from the snapshots. Their `valid_to` is `9999-12-31` for the current version rather than `NULL`, so a range join needs no `COALESCE`. **SCD1 dimensions** (`dim_account`, `dim_sales_rep`) keep only the current state.
- **Unknown members.** Each dimension has a row with key `-1`, and facts point there when a lookup fails. Facts never hold a NULL key, and the `relationships` tests check every key against its dimension.
- **Snapshot replay.** A dbt snapshot only sees the data as it is on the day it runs, so a single build cannot capture history ([ADR 0002](decisions/0002-snapshot-per-day-scd2.md)). `q2c-backfill` therefore builds the snapshot inputs with `as_of_date` set to each day in turn, takes that day's snapshot, and then runs one full `dbt build` as at the last day. Two reconciliation tests rebuild the history straight from staging and compare it with the snapshots, so a broken replay fails the build. A plain `dbt build` on an empty warehouse therefore fails those two tests, by design.

## Orchestration (Dagster)

Dagster runs the pipeline. The decision and its trade-offs are in [ADR 0010](decisions/0010-dagster-orchestration.md). The code is in `src/q2c/orchestration/`.

```mermaid
flowchart LR
    subgraph bronze[bronze group]
        G[bronze_generator<br/>10 table assets]
    end
    subgraph staging[staging group]
        S[stg_* views]
    end
    subgraph intermediate[intermediate group]
        I[int_* models]
        C[int_*__current views]
    end
    subgraph snapshots[snapshots group]
        P[snp_cpq__product<br/>snp_cpq__price_list_item]
    end
    subgraph marts[marts group]
        M[dim_* and fct_* tables]
    end
    G --> S
    S --> I
    S --> C
    C --> P
    I --> M
    P --> M
    S --> M
```

- **Software-defined assets.** Each table, file and dbt model is an asset, so Dagster knows what each one depends on and what is stale. The bronze tables use the same keys as the dbt sources (`["crm", "account"]`), so one lineage graph runs from the generator to the marts. dbt tests become asset checks, so a failing test shows against the asset it belongs to.
- **Daily partitions map to `as_of_date`.** A partition is one day. Building partition `D` sets `as_of_date` to `D`, which is the same replay as in [ADR 0002](decisions/0002-snapshot-per-day-scd2.md).
- **Single-run backfill.** Both asset definitions use `BackfillPolicy.single_run()`. A range of days is one Dagster run, not one run per day.
- **Replay, then the final build.** For a range, the generator writes every day in the range. The warehouse asset then takes the snapshots for all but the last day in a separate process (`q2c-backfill --skip-final-build`), so DuckDB is closed before the dagster-dbt build opens it. The build then runs as at the last day, with every model and test reporting back to Dagster.
- **One writer.** Every asset that writes to bronze or the warehouse is in the `duckdb_warehouse` pool, and `dagster_home/dagster.yaml` limits that pool to one. A scheduled run and a manual backfill cannot write at the same time.
- **Schedule.** `daily_pipeline_schedule` runs at 02:00 UTC for the previous day's partition. It ships switched off, because snapshots must be taken in date order.
- **Ordering guard.** Before building, the dbt asset checks that the previous day's partition has already been processed. If it hasn't, the run fails with a message naming the missing day, rather than leaving a permanent hole in the SCD2 history. Backfilling the gap as one range fixes it ([ADR 0010](decisions/0010-dagster-orchestration.md)).
- **Failure behaviour.** If a snapshot replay fails, the run stops before the final build. Rerunning is safe, because snapshot replay only records versions that are new. If a dbt test fails in the final build, the tables built before it stay in place until the next successful run, and Dagster marks the check as failed.

## Serving (Streamlit dashboard)

The dashboard is the last hop, and it reads the gold layer only: the `marts` schema. It never touches bronze, silver or the snapshots, and it never writes. The design is in [ADR 0011](decisions/0011-dashboard-metrics.md).

- **Metrics and presentation are separate.** `src/q2c/dashboard/metrics.py` holds every definition, as one SQL query per metric over `marts`, each returning a Polars DataFrame. `dashboard/app.py` only lays out the filters, tiles and charts and draws what the metrics return. A number that's wrong is wrong in one place, and the metrics can be tested against a small hand-built fixture without a browser. The definitions are in the [data dictionary](data_dictionary.md#dashboard-metrics).
- **Short-lived, read-only connections.** Each query opens a read-only DuckDB connection, runs, and closes it. DuckDB allows one writer at a time, so a connection held open between page loads would block the nightly pipeline from writing. Held only for the length of a query, a pipeline run is blocked for as little time as possible. If the file is still locked, or the gold tables aren't built, the page says so instead of failing.
- **Cached results.** Each metric is cached with `st.cache_data` for five minutes. The key includes the warehouse path, the file's last-modified time and the filters (a frozen dataclass, so it hashes cleanly). Changing any of them gives a fresh result, so a pipeline run that rewrites the warehouse shows up on the next page load. Errors aren't cached.
- **Point in time.** Every metric follows the period filter except the open pipeline, which is a snapshot as at the data date. The region filter applies to all of them. The data dictionary lists each metric's rules.

## Generator

The generator is the bronze source, and it has three main parts:

- **Deterministic replay.** One seeded random number generator drives the simulation, and the simulation always starts from `--start`. Nothing is saved between runs, so the same seed gives the same data, and any single day can be regenerated by replaying up to it. See [ADR 0003](decisions/0003-deterministic-replay-generator.md).
- **Incremental daily partitions.** Each partition holds only the rows created or changed that day, the way a change-data extract does. That is what the SCD2 snapshots need. Writes replace a partition rather than appending, so a rerun cannot duplicate rows.
- **Dirty mode.** `--dirty` adds known problems (duplicate rows, null foreign keys, late-arriving rows and inconsistent casing) at documented rates. It uses its own random stream, so the clean data underneath is the same with or without the flag. The dbt tests in later milestones will check that they catch these issues. The bronze writer enforces the column contract described in [ADR 0004](decisions/0004-bronze-schema-contract.md). The [data dictionary](data_dictionary.md) lists the rates.
