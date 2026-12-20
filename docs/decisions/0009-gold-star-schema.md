# 0009: Gold star schema: point-in-time joins, unknown members and a replay runner

**Status:** accepted · **Date:** 20/12/2026

## Context

The gold layer serves the dashboard and anyone querying the warehouse. It's a Kimball star schema: three facts (`fct_quote_line`, `fct_opportunity`, `fct_opportunity_stage_history`) around shared dimensions, with `dim_product` and `dim_price` kept as SCD Type 2. Three design questions needed answers.

## 1. Which dimension version does a fact join to?

A quote line priced in March must show March's list price and product name, even after a July reprice or rename.

- *Join to the current version.* Easy, but it rewrites history: old quotes would look as if they'd been priced at today's list.
- **Point-in-time join (chosen):** each line joins to the version where `valid_from <= created_at < valid_to`. Validity comes from the source's own `modified_at` (dbt snapshot `timestamp` strategy), so a quote raised an hour after a price change picks up the new price.

A singular test checks that every fact row's `list_price` equals the joined `dim_price.list_price`. A second test rebuilds the price history straight from the staging versions with window functions and checks it matches the snapshot (option 2 in ADR 0002, used here as an independent check).

## 2. What happens when a foreign key is missing?

- *Inner join*, which silently drops fact rows. Or *NULL keys*, which break `relationships` tests and leave blanks in every BI tool.
- **Unknown member (chosen):** every dimension has a row with surrogate key `'-1'` and `'Unknown'` attributes, and facts `COALESCE` missing keys to it. Totals stay complete, and "Unknown" shows up in reports where it can be investigated. The null-key tests in silver (ADR 0007) still flag the underlying problem.

## 3. How does the history get built before Dagster exists?

Snapshots need one run per day (ADR 0002). I wrote `q2c-backfill`, a small runner that replays each day's snapshot through dbt's Python API and then runs one full `dbt build`. It parses the project once and reuses the manifest. Measured on my laptop, that cut each day from about 1–1.8s to about 0.45s, because dbt otherwise reparses everything when `--vars` changes. Dagster's daily partitions in milestone 5 will call the same `snapshot_day` function, so there's one implementation of "process a day".

## Other choices

- **Surrogate keys** are `dbt_utils.generate_surrogate_key` hashes, over the natural key plus `valid_from` for SCD2 dimensions. Deterministic hashes, rather than sequences, keep rebuilds idempotent.
- **`dim_date`** carries a UK April–March financial year (FY2025 = April 2024 to March 2025) alongside the calendar.
- **`dim_price`** stores `previous_list_price` and `price_change_pct` per version, so "price change impact" is a simple query.
- **Facts are full-refresh tables.** At this size a rebuild takes seconds and is trivially idempotent. Incremental models would be the next step at scale.

## Consequences

- A single `dbt build` over all the data, with no replay, leaves each SCD2 dimension with one version, so the snapshot reconciliation tests fail (and dbt then skips the facts and the point-in-time test downstream). That's deliberate: it shows the replay is needed, and CI runs the replay.
- A full-year replay takes a few minutes. That's fine locally and in CI with a shorter range.
- **Price list attributes are type 1 inside an SCD2 dimension.** `dim_price` tracks each item's `list_price` history, but `price_list_name` and `currency` come from the current price list, which isn't snapshotted. If a price list were renamed, every historical version would show the new name. The generator never renames or re-currencies a price list, so I've accepted this for now. The fix is a third snapshot on `price_list` and a point-in-time join in `dim_price`.
