# Quote-to-Cash Lakehouse

An end-to-end data engineering project that models the quote-to-cash process: from CRM opportunities through CPQ quotes, discounts and approvals to won deals.

Synthetic CRM and CPQ data lands as raw Parquet (**bronze**), is cleaned and conformed with dbt (**silver**), and is published as a **star schema** with **SCD Type 2** history (**gold**). The pipeline is orchestrated with Dagster, tested in CI, and served to a Streamlit dashboard.

> **Status:** milestone 6 (Streamlit dashboard) complete. See [Roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
    G[Synthetic generator<br/>Faker + Polars] -->|Parquet| B[(Bronze<br/>data/bronze)]
    B -->|dbt staging| S[(Silver<br/>stg_ / int_)]
    S -->|dbt snapshots + marts| Gd[(Gold<br/>star schema)]
    Gd --> D[Streamlit dashboard]
    O[Dagster] -.orchestrates.-> G
    O -.orchestrates.-> S
    O -.orchestrates.-> Gd
```

More detail in [docs/architecture.md](docs/architecture.md). Design decisions are recorded in [docs/decisions/](docs/decisions/).

## Tech stack

| Concern | Tool |
|---|---|
| Language / packaging | Python 3.12, uv |
| Synthetic data | Faker, Polars, PyArrow |
| Warehouse | DuckDB |
| Transformation | dbt-core + dbt-duckdb |
| Orchestration | Dagster (software-defined assets) |
| Dashboard | Streamlit, Altair, Polars |
| Quality | pytest, ruff, sqlfluff, GitHub Actions |

## Getting started

Prerequisites: [uv](https://docs.astral.sh/uv/) (`brew install uv`). uv installs Python 3.12 for you.

```bash
uv sync
cp .env.example .env
uv run q2c-generate --start 2025-01-01 --days 365 --seed 42
```

This writes a year of bronze Parquet to `data/bronze/`. The generator is deterministic, so the same `--start` and `--seed` always give the same files. A few useful variants:

```bash
# Add known data-quality issues. Write them to a separate folder so the clean data stays intact.
uv run q2c-generate --start 2025-01-01 --days 365 --seed 42 --dirty --output data/bronze-dirty

# Regenerate a single day (2025-03-03). The simulation replays from --start, but only
# the final day is written, because --days 62 ends on 2025-03-03.
uv run q2c-generate --start 2025-01-01 --days 62 --seed 42 --write-from 2025-03-03
```

Rerunning a day replaces its partition, so it never creates duplicates. The reasoning is in [ADR 0003](docs/decisions/0003-deterministic-replay-generator.md).

### Build the warehouse

The warehouse is a dbt project in `transform/`. It reads the bronze Parquet in place and builds the silver models, the SCD2 snapshots and the gold star schema into `data/warehouse.duckdb`.

```bash
uv run q2c-backfill --start 2025-01-01 --end 2025-12-31 --fresh
```

`q2c-backfill` is the lightweight path: no UI, no Dagster, and it's what CI uses. Use it, not a plain `dbt build`. A dbt snapshot only records the data as it is on the day it runs ([ADR 0002](docs/decisions/0002-snapshot-per-day-scd2.md)). So the backfill replays each day in turn, takes that day's snapshot, and then runs one full build and all the tests as at the last day. `--fresh` deletes the warehouse first, so the snapshots start empty. The full year takes about four minutes. The design is in [ADR 0009](docs/decisions/0009-gold-star-schema.md).

A plain `dbt build` on an empty warehouse fails the two snapshot reconciliation tests, because there is no daily history yet. That is expected.

> **Gotcha:** `--skip-final-build` only takes the daily snapshots. The staging views are then left as at the last replayed day, so the marts won't match the current data. Run the backfill again without the flag, or run `uv run dbt build --project-dir transform --profiles-dir transform`, before you query.

Any number of days builds: tables with nothing new that day get a schema-only file, so every source always has its columns. Quotes only start on 16 January 2025, so use at least 30 days if you want the quote models to have rows.

### Run the pipeline with Dagster

Dagster runs the same pipeline as software-defined assets, with one partition per day, and a UI to watch each run and check.

```bash
export DAGSTER_HOME="$PWD/dagster_home"
uv run dagster dev
```

Open the UI at `http://localhost:3000`. To backfill the history, use the partition backfill in the UI, or run it from the terminal as one run:

```bash
DAGSTER_HOME="$PWD/dagster_home" uv run dagster asset materialize \
  -m q2c.orchestration.definitions --select '*' --partition-range 2025-01-01...2025-12-31
```

That takes about seven minutes. It generates the bronze data, replays the snapshots one day at a time, and then runs the full build. Each dbt test shows up in Dagster as an asset check.

The daily schedule (`daily_pipeline_schedule`, 02:00 UTC) ships switched off. Turn it on in the UI only after the history is backfilled. Snapshots must be taken in date order, so the pipeline enforces it: if a night is missed or fails, the next run refuses to start and names the missing day. Backfill the gap as one range and it catches up.

DuckDB allows one writer at a time. Every asset that writes to bronze or the warehouse is in the `duckdb_warehouse` pool, and `dagster_home/dagster.yaml` limits that pool to one run at a time. So a scheduled run and a manual backfill can't write to the database at once.

## Data quality

The dirty dataset exists to prove the tests catch real problems. Generate it, then build against it:

```bash
uv run q2c-generate --start 2025-01-01 --days 365 --seed 42 --dirty --output data/bronze-dirty
Q2C_BRONZE_PATH=data/bronze-dirty Q2C_WAREHOUSE_PATH=data/warehouse-dirty.duckdb \
  uv run q2c-backfill --start 2025-01-01 --end 2025-12-31 --fresh
```

This build is meant to fail. It fails on exactly four `not_null` tests, all on foreign keys the generator blanked out:

| Column | Rows failing |
|---|---|
| `stg_cpq__quote_line.product_id` | 31 |
| `stg_crm__opportunity.contact_id` | 7 |
| `stg_crm__contact.account_id` | 3 |
| `stg_crm__opportunity.account_id` | 2 |

Staging fixes the other kinds of dirt. It drops exact duplicates, maps casing to canonical values and orders late-arriving rows by the source's own `modified_at`. A null foreign key has no safe fix, because I can't know which account or product it should point to, so staging leaves it null and the tests fail. That is the fix-or-flag decision in [ADR 0007](docs/decisions/0007-staging-grain-and-fix-vs-flag.md).

dbt skips anything downstream of a failed test, so `dbt build` doesn't reach the intermediate models on dirty data. Running `dbt run` and then `dbt test` separately shows every intermediate and business-rule test still passes on dirty data, so the fixes in staging hold.

## Star schema

The gold layer is a star schema in the `marts` schema. Three facts sit at the centre, and each joins to shared dimensions. Keys are surrogate keys, and `dim_product` and `dim_price` are SCD Type 2, so a fact joins to the version that was valid when the event happened.

```mermaid
erDiagram
    fct_quote_line }o--|| dim_product : product_sk
    fct_quote_line }o--|| dim_price : price_sk
    fct_quote_line }o--|| dim_account : account_sk
    fct_quote_line }o--|| dim_sales_rep : sales_rep_sk
    fct_quote_line }o--|| dim_date : quote_date_key
    fct_opportunity }o--|| dim_account : account_sk
    fct_opportunity }o--|| dim_sales_rep : sales_rep_sk
    fct_opportunity }o--|| dim_date : created_date_key
    fct_opportunity }o--|| dim_date : close_date_key
    fct_opportunity_stage_history }o--|| fct_opportunity : opportunity_id
    fct_opportunity_stage_history }o--|| dim_account : account_sk
    fct_opportunity_stage_history }o--|| dim_sales_rep : sales_rep_sk
    fct_opportunity_stage_history }o--|| dim_date : stage_entered_date_key
    dim_product {
        varchar product_sk
        varchar product_id
        timestamp valid_from
        timestamp valid_to
    }
    dim_price {
        varchar price_sk
        varchar price_list_item_id
        timestamp valid_from
        timestamp valid_to
    }
    dim_account { varchar account_sk }
    dim_sales_rep { varchar sales_rep_sk }
    dim_date { integer date_key }
```

The [data dictionary](docs/data_dictionary.md#gold-layer) lists every column, and [ADR 0009](docs/decisions/0009-gold-star-schema.md) explains the design.

## Synthetic data

The generator simulates a year of sales activity across two systems: a CRM (accounts, contacts, sales reps and opportunities) and a CPQ (products, price lists, quotes, quote lines and discount approvals). It runs on working days only, and:

- starts with 25 sales staff (4 of them managers) and 300 accounts across the UK, Ireland, Germany, France, the Netherlands and the US, then adds roughly one new account every four working days;
- creates two to six opportunities per working day and moves each through Qualify, Develop, Propose and Close;
- prices quotes in GBP, EUR or USD depending on the account's country, and requires manager approval for any line discount above 20%;
- revises quotes after a rejection or at the customer's request, so each deal can have several versions;
- reprices products monthly and mid-month, applies a 3% uplift each January, renames products, promotes reps and moves accounts between owners, which gives the SCD2 dimensions real history to track.

For 365 days with seed 42, the output looks like this:

| Measure | Value |
|---|---|
| Distinct opportunities | 983 |
| Win rate (won ÷ closed deals) | 34% (296 of 872) |
| Bronze rows written | 14,141 across 10 tables (3,650 daily partitions, including empty ones) |

Bronze rows are change events, not entities. A deal that changes on five different days appears five times, which is why the opportunity table has 3,522 rows for 983 deals.

All names, prices and addresses are invented. Names come from Faker, and the product catalogue is made up. The [data dictionary](docs/data_dictionary.md) documents every table and column.

## Dashboard

A Streamlit app reads the gold star schema and answers the questions a sales leader would ask of this data: how often we win, how much we discount, what's in the pipeline, how long quotes take to close, and what list price changes have done to revenue.

It has a date range and a sales region filter, five headline tiles, and five charts. Each chart has a **Show data** table underneath it, so every number can be checked. The app only reads the `marts` schema, and it never writes.

Run it once the warehouse is built:

```bash
uv run streamlit run dashboard/app.py
```

Then open http://localhost:8501. The server binds to localhost only (`.streamlit/config.toml`). If the warehouse is missing, locked by a pipeline run or not yet built, the page says so rather than showing a stack trace.

The metrics, with their exact definitions, are in the [data dictionary](docs/data_dictionary.md#dashboard-metrics). In brief:

- **Win rate:** won ÷ (won + lost) for deals closed in the period. Open deals are left out.
- **Average discount:** total discount ÷ total list value, weighted by value rather than a simple average of percentages, on the latest version of each quote.
- **Open pipeline:** estimated GBP value of open deals by stage, as at the data date.
- **Median quote cycle:** days from first quote to accepted quote, for deals won in the period.
- **Price change impact:** extra net revenue on accepted lines priced after a list price change, against the price before it. Price cuts show as negative.

On the seed 42 dataset for 2025 the figures are a 33.9% win rate (296 won of 872 closed), an 11.5% average discount, £5.47m open across 111 opportunities, a 25-day median quote cycle and +£120k from price changes.

The metric logic lives in `src/q2c/dashboard/metrics.py`, separate from the page in `dashboard/app.py`, so it's unit-tested against a small hand-built fixture without a browser. The reasoning for the metrics layer, the read-only short-lived connections and the caching is in [ADR 0011](docs/decisions/0011-dashboard-metrics.md).

## Running the checks

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest
uv run sqlfluff lint transform/models transform/tests transform/snapshots
uv run q2c-backfill --start 2025-01-01 --end 2025-01-30 --fresh
DAGSTER_HOME="$PWD/dagster_home" uv run dagster definitions validate -m q2c.orchestration.definitions
```

CI runs the same steps on every push and pull request, after generating a 30-day dataset. The pytest suite includes a short end-to-end Dagster run, which uses its own temporary folders.

## Repository layout

```
src/q2c/generator/      synthetic data generator
src/q2c/ingest/         bronze layer helpers
src/q2c/orchestration/  Dagster definitions
src/q2c/dashboard/      dashboard metrics (SQL over the gold layer)
transform/              dbt project
dashboard/              Streamlit app
tests/                  pytest suite
docs/                   architecture, data dictionary, ADRs
```

## Roadmap

1. ~~Repo scaffold, uv project, lint/test/CI skeleton~~
2. ~~Data generator (full history, incremental, dirty mode)~~
3. ~~dbt staging and intermediate models~~
4. ~~SCD2 snapshots and gold star schema~~
5. ~~Dagster end-to-end pipeline with a daily schedule~~
6. ~~Streamlit dashboard~~
7. Documentation polish
8. Stretch: Azure deployment with Terraform/Bicep

All data in this project is synthetic.
