# Quote-to-Cash Lakehouse

An end-to-end data platform for the quote-to-cash process: CRM opportunities and CPQ quotes, discounts and approvals, through to won revenue.

It generates realistic synthetic source data, lands it in a **medallion lakehouse** and models it into a **star schema with SCD Type 2 history**. **Dagster** orchestrates it, tests run at every layer, and a **Streamlit** dashboard serves the results.

I work with CPQ and CRM systems day to day, so I built the pipeline I'd want behind them, using open-source tools that run on a laptop, chosen so each piece has a clear Azure equivalent.

**[Open the live dashboard](https://quote-to-cash-lakehouse.streamlit.app)**. It's on free hosting, so if it's asleep, click the button to wake it and give it a minute.

[![The dashboard: win rate, average discount, open pipeline, quote cycle time and price change impact, with period and region filters](docs/images/dashboard.jpg)](https://quote-to-cash-lakehouse.streamlit.app)

## What it demonstrates

| Skill | Where to look |
|---|---|
| **Medallion architecture** (bronze, silver, gold) | Raw Parquet change events, version-grain dbt staging, and gold marts. [Architecture](docs/architecture.md) |
| **Dimensional modelling** | A star schema with three facts and five conformed dimensions, surrogate keys, unknown members and stated grains. [ADR 0009](docs/decisions/0009-gold-star-schema.md) |
| **SCD Type 2 and point-in-time joins** | Product and price history from dbt snapshots, joined to the version valid when each quote was raised. [ADR 0002](docs/decisions/0002-snapshot-per-day-scd2.md) |
| **Idempotent, incremental pipelines** | Daily partitions that replace rather than append, a deterministic generator, and reruns of a day that give identical results. [ADR 0003](docs/decisions/0003-deterministic-replay-generator.md) |
| **Orchestration** | Dagster software-defined assets with daily partitions, single-run backfills, dbt tests as asset checks, and a schedule. [ADR 0010](docs/decisions/0010-dagster-orchestration.md) |
| **Write-audit-publish** | Every build is tested in a private copy and swapped in only if it passes. [ADR 0013](docs/decisions/0013-write-audit-publish.md) |
| **Data quality** | 241 dbt tests, including business rules and SCD2 integrity, proved against a deliberately dirty dataset. [Below](#data-quality-proved-not-assumed) |
| **Software engineering** | 104 pytest tests, ruff and sqlfluff, a schema contract every bronze batch must match, and GitHub Actions CI that builds the warehouse end to end. |
| **Metrics and BI** | Metric definitions in one tested module, separate from the dashboard. [ADR 0011](docs/decisions/0011-dashboard-metrics.md) |
| **Documentation** | Thirteen architecture decision records, a full [data dictionary](docs/data_dictionary.md) and a [run guide](docs/running.md). |

## Architecture

```mermaid
flowchart LR
    GEN[Synthetic CRM + CPQ<br/>generator] -->|Parquet, daily partitions| BRZ[(Bronze)]
    BRZ -->|dbt staging| SLV[(Silver<br/>versioned, cleaned)]
    SLV -->|dbt snapshots| SNP[(SCD2 history)]
    SLV -->|dbt marts| GLD[(Gold<br/>star schema)]
    SNP --> GLD
    GLD --> DASH[Streamlit dashboard]
    DAG{{Dagster}} -.daily partitions.-> GEN
    DAG -.-> SLV
    DAG -.-> GLD
```

| Layer | What happens | Built with |
|---|---|---|
| Sources | Ten tables shaped like a Dynamics-style CRM and a DealHub-style CPQ, written as change events | Python, Faker, PyArrow |
| Bronze | Raw Parquet, one Hive partition per table per day, checked against a schema contract | PyArrow |
| Silver | One row per entity version, cleaned, deduplicated and converted to GBP | dbt on DuckDB |
| Gold | Facts and dimensions; product and price history kept as SCD2 | dbt snapshots and marts |
| Serving | Five sales metrics with period and region filters | Streamlit, Altair |

The full picture, including how each piece would move to Azure, is in [docs/architecture.md](docs/architecture.md). The project runs entirely on free, open-source tools; the Azure version is designed but not deployed, because it needs a paid subscription.

## Problems worth talking about

**Building SCD2 history from a single build.** A dbt snapshot only records the data as it is on the day it runs, so a one-off build of a year's data has no history at all. The pipeline replays the snapshots one day at a time, and two reconciliation tests rebuild the history independently from staging and fail the build if they disagree. ([ADR 0002](docs/decisions/0002-snapshot-per-day-scd2.md))

**Never pricing an old quote at today's price.** Facts join to the dimension version that was valid when the event happened (`valid_from <= event time < valid_to`). On the full year, 1,548 quote lines are priced on a list price that has since changed, and a dbt test checks every line against the price valid at quote time. That history is what makes the "price change impact" metric possible.

**Refusing to skip a day.** If a nightly run fails, the next night must not snapshot over the gap, or that day's changes are lost for good. Before building, the warehouse step confirms the previous day was processed, and if it wasn't, it refuses to start and names the missing day. ([ADR 0010](docs/decisions/0010-dagster-orchestration.md))

**Never showing a build that failed.** The pipeline builds and tests a copy of the warehouse, then swaps it in with one atomic rename. The subtle part is the history: a day only counts as processed once it's published, or the next night would snapshot over a day the live warehouse never got. ([ADR 0013](docs/decisions/0013-write-audit-publish.md))

**Multi-currency revenue that doesn't drift.** Deals are stored in their own currency with the exchange rate fixed when they're created, and converted to GBP in the intermediate layer. Won revenue reconciles to the penny between the opportunity fact and the accepted quote lines. ([ADR 0006](docs/decisions/0006-multi-currency-opportunities.md))

## Data quality, proved not assumed

The generator has a `--dirty` mode that injects known problems at documented rates: duplicate rows, null foreign keys, late-arriving rows and inconsistent casing. Staging fixes what has one right answer and flags what doesn't ([ADR 0007](docs/decisions/0007-staging-grain-and-fix-vs-flag.md)). On the full-year dirty dataset, the build fails on exactly the four tests it should. They check each record's current version, and CI repeats the proof on a shorter range:

| Failing test | Rows | Why it can't be fixed automatically |
|---|---|---|
| `not_null` on `stg_cpq__quote_line.product_id` | 31 | No way to know which product the line was for |
| `not_null` on `stg_crm__opportunity.contact_id` | 7 | No way to know the contact |
| `not_null` on `stg_crm__contact.account_id` | 3 | No way to know the account |
| `not_null` on `stg_crm__opportunity.account_id` | 2 | No way to know the account |

Duplicates, casing and late arrivals are all repaired in staging, and every business-rule test still passes on the dirty data.

## The data

Seed 42 over 2025 gives 14,141 bronze change events across 10 tables, describing 983 opportunities across 360 accounts in the UK, Ireland, mainland Europe and the US. Deals move through Qualify, Develop, Propose and Close; quotes are revised after rejections; discounts above 20% need a manager's approval; and products are renamed and repriced through the year, so the SCD2 dimensions have real history to track.

The dashboard's headline figures for 2025: a **33.9% win rate** (296 of 872 closed deals), an **11.5% value-weighted average discount**, **£5.47m** of open pipeline, a **25-day median** from first quote to acceptance, and **+£120k** of net revenue from list price changes.

All names, companies, products and prices are invented. No real company or customer data is used anywhere.

## Quick start

You need [uv](https://docs.astral.sh/uv/) (`brew install uv`). Everything else, including Python 3.12, it installs for you.

```bash
uv sync
uv run dbt deps --project-dir transform --profiles-dir transform
uv run q2c-generate --start 2025-01-01 --days 365 --seed 42
uv run q2c-backfill --start 2025-01-01 --end 2025-12-31 --fresh
uv run streamlit run dashboard/app.py
```

That generates a year of data, builds and tests the warehouse (about four minutes), and opens the dashboard at http://localhost:8501. To run the same pipeline in Dagster, check the dirty data, or run the test suite, see the [run guide](docs/running.md).

## Tech stack

| Concern | Tool |
|---|---|
| Language and packaging | Python 3.12, uv |
| Synthetic data | Faker, Polars, PyArrow |
| Warehouse | DuckDB |
| Transformation | dbt-core, dbt-duckdb, dbt_utils |
| Orchestration | Dagster, dagster-dbt |
| Dashboard | Streamlit, Altair |
| Quality | pytest, ruff, sqlfluff, GitHub Actions |

## Repository layout

```
src/q2c/generator/      synthetic CRM and CPQ data generator
src/q2c/ingest/         bronze writer and schema contract
src/q2c/orchestration/  Dagster assets, job and schedule; the backfill runner
src/q2c/dashboard/      dashboard metrics (SQL over the gold layer)
transform/              dbt project: staging, intermediate, snapshots, marts, tests
dashboard/              Streamlit app
tests/                  pytest suite
docs/                   architecture, data dictionary, run guide, decision records
```

## Roadmap

1. ~~Repo scaffold, uv project, lint, test and CI skeleton~~
2. ~~Data generator (full history, incremental, dirty mode)~~
3. ~~dbt staging and intermediate models~~
4. ~~SCD2 snapshots and gold star schema~~
5. ~~Dagster end-to-end pipeline with a daily schedule~~
6. ~~Streamlit dashboard~~
7. ~~Documentation polish~~
8. ~~Azure design~~: bronze on ADLS Gen2, the warehouse on Fabric or Databricks, secrets in Key Vault, infrastructure as Terraform or Bicep. **Designed but not deployed:** it needs a paid Azure subscription and a Fabric or Databricks licence, and I've kept this project free to run ([the design](docs/architecture.md#from-laptop-to-cloud), [ADR 0012](docs/decisions/0012-azure-as-design-not-deployment.md)).

## Licence

The code is released under the [MIT licence](LICENSE).
