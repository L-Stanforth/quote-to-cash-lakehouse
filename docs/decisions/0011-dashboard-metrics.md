# 0011: Serve the dashboard from a tested metrics layer over the gold star schema

**Status:** accepted · **Date:** 20/12/2026

## Context

Milestone 6 is a Streamlit dashboard showing win rate, average discount, pipeline value, quote cycle time and price change impact. Readers should be able to filter by period and sales region. Three questions came up:

1. Where do the metric definitions live, so they're consistent and testable?
2. Does the dashboard read pre-aggregated tables or query the star schema live?
3. How does a dashboard share a DuckDB file with a pipeline that writes to it every night?

## Options

**Where the metrics live**

1. **SQL inline in the Streamlit script.** Quickest, but every number is only testable by clicking around, and definitions drift between charts.
2. **A metrics module** (`q2c.dashboard.metrics`): one function per metric, SQL over the marts, returning a Polars DataFrame. The app only renders.
3. **dbt's semantic layer (MetricFlow).** The "proper" answer at scale, but it needs dbt Cloud or extra tooling to query, which is too much for a local portfolio project.

**Aggregated tables or live queries**

1. **Aggregate marts in dbt** (e.g. `mart_win_rate_monthly`). Fast and tested by dbt, but every new filter needs a new grain or table.
2. **Query the star schema at read time** with the reader's filters. This is how Power BI works over a star schema: facts and conformed dimensions, sliced at query time. DuckDB answers these in milliseconds at this volume.

**Sharing the DuckDB file**

DuckDB allows one process to have the file open for writing. A dashboard that holds a connection open would block the nightly run, and a running pipeline blocks the dashboard from opening the file.

## Decision

- **A metrics module plus a thin app (option 2).** Each metric is defined once, with its definition in the module docstring. Unit tests run against a tiny hand-built gold fixture where I worked out every expected value by hand. A Streamlit `AppTest` checks the real app renders the same figures.
- **Live queries over the star schema.** Filters are bound as query parameters (`$start_key`, `$end_key`, `$regions`), never string-formatted into SQL.
- **The dashboard reads the `marts` schema only.** Even "data as at" comes from the latest activity in the gold facts, not from the silver horizon model.
- **Short-lived, read-only connections.** Every query opens and closes its own connection. Results are cached for 5 minutes, keyed on the warehouse path, its last-modified time and the filters, so a rebuild is picked up on the next page load. If the file is locked mid-pipeline, the app says so and asks the reader to try again, instead of crashing.
- **Metric definitions I chose:**
  - **Win rate** = won ÷ (won + lost) by close date. Open deals are excluded, because they haven't had the chance to win or lose yet.
  - **Money in GBP** uses each deal's own exchange rate from `fct_opportunity`, not a rate worked back from each line's net price, which a 100%-discounted line doesn't have.
  - **Average discount** is value-weighted: total discount ÷ total list value on each quote's latest version. A simple average of line percentages lets a 30% discount on a £50 cable count as much as 10% off a £100k licence. On the full year it's 11.5% weighted against 11.4% unweighted, so close here, but the weighted figure is the one finance would use. It covers discounts offered (the latest version of every quote, whatever its status), not only discounts on won business.
  - **Open pipeline** is unweighted estimated value of opportunities open at the data date. It's point-in-time, so the period filter doesn't apply to it, and the tile's help text says so.
  - **Quote cycle time** is the median days from first quote to accepted quote, for deals won in the period. The median is robust to the long tail.
  - **Price change impact** = quantity × (new list price − previous list price) × (1 − discount), converted to GBP, on accepted quote lines priced on a version that followed a change. It answers "what did the price change itself earn us?" This needs the SCD2 `dim_price` (ADR 0009) and the point-in-time fact join; without history this metric can't be calculated at all.
- **Local only.** `.streamlit/config.toml` binds the server to localhost and turns off Streamlit's usage statistics.

## Consequences

- Every number on the dashboard has a unit test, and the definitions are readable in one file. This is the same split as Power BI measures and visuals.
- A new filter is a new parameter in the SQL, not a new dbt model.
- The dashboard can be briefly unavailable while the pipeline writes. That's acceptable for a nightly batch. In a cloud deployment the readers would query a separate serving copy (e.g. a Fabric SQL endpoint or MotherDuck), which removes the contention.
- **Price change impact compares only with the immediately previous price.** A product changed twice is measured against its second-to-last price, not its price on 1 January. That's the more useful question ("did this change pay off?"), but it doesn't give total uplift since a baseline.
- Altair comes with Streamlit, so the charts add no dependency beyond Streamlit itself.

## Addendum (22/12/2026)

The pipeline now builds in a copy and swaps it in, so it no longer locks the dashboard out. The short-lived connections stay, because they're how a reader picks up the new file. See [ADR 0013](0013-write-audit-publish.md).

The dashboard is also [hosted publicly](https://quote-to-cash-lakehouse.streamlit.app) now. It reads a small gold-only export of the synthetic data, so the pipeline and the warehouse stay local.
