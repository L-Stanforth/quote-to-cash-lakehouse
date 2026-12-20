"""Dashboard metrics, defined once as SQL over the gold star schema.

Each function takes an open DuckDB connection and a ``Filters`` and returns a Polars
DataFrame. The Streamlit app only renders what these return, so every number on the
dashboard can be unit-tested without a browser (ADR 0011).

The dashboard reads the ``marts`` schema only. Definitions:

* **Win rate**: won / (won + lost) for opportunities closed in the period. Open deals
  are left out, because they haven't had the chance to win or lose yet.
* **Average discount**: value-weighted, ``SUM(discount_amount) / SUM(list_amount)`` on
  the latest version of each quote raised in the period. A 30% discount on a £50 cable
  shouldn't count as much as 10% off a £100k licence.
* **Open pipeline**: estimated value (GBP) of opportunities still open at the data date,
  by stage. It's a point-in-time figure, so the date filter doesn't apply.
* **Quote cycle time**: days from first quote to accepted quote, for deals won in the
  period.
* **Price change impact**: extra net revenue (GBP) on accepted quote lines because they
  were priced on a list price version that followed a price change, compared with the
  version before it. Price cuts show as negative.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb
import polars as pl

_REPO_ROOT = Path(__file__).resolve().parents[3]

# Quotes above this discount need approval (business rule from the CPQ source).
APPROVAL_THRESHOLD_PCT = 20

OPEN_STAGES = ("Qualify", "Develop", "Propose")


@dataclass(frozen=True)
class Filters:
    """What the reader has picked. Dates are inclusive; at least one region is needed."""

    start: date
    end: date
    regions: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.start > self.end:
            raise ValueError(f"Period starts ({self.start}) after it ends ({self.end}).")

    def params(self) -> dict[str, object]:
        return {
            "start_key": date_key(self.start),
            "end_key": date_key(self.end),
            "regions": list(self.regions),
        }


def date_key(day: date) -> int:
    """The integer key dim_date uses, e.g. 20250131."""
    return day.year * 10_000 + day.month * 100 + day.day


def warehouse_path() -> Path:
    """The DuckDB file (env ``Q2C_WAREHOUSE_PATH``), relative paths from the repo root."""
    path = Path(os.environ.get("Q2C_WAREHOUSE_PATH", "data/warehouse.duckdb")).expanduser()
    return path if path.is_absolute() else _REPO_ROOT / path


def connect(path: Path | None = None) -> duckdb.DuckDBPyConnection:
    """Open the warehouse read-only. Callers should close it quickly (see ADR 0011)."""
    return duckdb.connect(str(path or warehouse_path()), read_only=True)


def _query(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    filters: Filters | None,
    **extra: object,
) -> pl.DataFrame:
    params = {**(filters.params() if filters else {}), **extra}
    # Only pass the parameters this query uses: DuckDB rejects unused named parameters.
    used = {name: value for name, value in params.items() if f"${name}" in sql}
    return con.sql(sql, params=used).pl()


# GBP conversion uses each deal's own rate (ADR 0006: value_gbp = value / exchangerate),
# taken from fct_opportunity. Every quote line belongs to a deal in the same currency.
_DEAL_RATES = """
    SELECT
        opportunity_id,
        estimated_value_gbp / NULLIF(estimated_value, 0) AS to_gbp
    FROM marts.fct_opportunity
"""


# ---------------------------------------------------------------------------
# Filter options and context
# ---------------------------------------------------------------------------


def data_as_of(con: duckdb.DuckDBPyConnection) -> date | None:
    """Latest day with any activity in the gold facts (the dashboard's "today")."""
    sql = """
        WITH latest_keys AS (
            SELECT MAX(quote_date_key) AS latest_key
            FROM marts.fct_quote_line
            UNION ALL
            SELECT MAX(stage_entered_date_key)
            FROM marts.fct_opportunity_stage_history
            UNION ALL
            SELECT MAX(close_date_key)
            FROM marts.fct_opportunity
        )

        SELECT dates.full_date
        FROM marts.dim_date AS dates
        WHERE dates.date_key = (SELECT MAX(latest_keys.latest_key) FROM latest_keys)
    """
    rows = con.execute(sql).fetchall()
    return rows[0][0] if rows else None


def data_starts(con: duckdb.DuckDBPyConnection) -> date | None:
    """First day an opportunity was created."""
    sql = """
        SELECT dates.full_date
        FROM marts.dim_date AS dates
        WHERE dates.date_key = (
            SELECT MIN(opportunity.created_date_key)
            FROM marts.fct_opportunity AS opportunity
            WHERE opportunity.created_date_key > 0
        )
    """
    rows = con.execute(sql).fetchall()
    return rows[0][0] if rows else None


def regions(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Sales regions on any opportunity or quote line, including the "Unknown" member.

    Facts with a missing rep point at the unknown member, whose region is "Unknown", so
    they appear as their own option rather than vanishing from every filter.
    """
    sql = """
        WITH fact_reps AS (
            SELECT sales_rep_sk
            FROM marts.fct_opportunity
            UNION
            SELECT sales_rep_sk
            FROM marts.fct_quote_line
        )

        SELECT DISTINCT rep.region
        FROM fact_reps
        INNER JOIN marts.dim_sales_rep AS rep
            ON fact_reps.sales_rep_sk = rep.sales_rep_sk
        ORDER BY rep.region
    """
    return [row[0] for row in con.execute(sql).fetchall()]


# ---------------------------------------------------------------------------
# Headline figures
# ---------------------------------------------------------------------------


def kpis(con: duckdb.DuckDBPyConnection, filters: Filters) -> dict[str, float | int | None]:
    """The five headline numbers, plus the counts behind them."""
    win = win_rate_by_month(con, filters)
    discount = discount_by_month(con, filters)
    pipeline = pipeline_by_stage(con, filters)
    cycle = quote_cycle_times(con, filters)
    impact = price_change_impact_by_month(con, filters)

    won, closed = int(win["won"].sum()), int(win["closed"].sum())
    list_amount = float(discount["list_amount_gbp"].sum())
    return {
        "win_rate": won / closed if closed else None,
        "won": won,
        "closed": closed,
        "avg_discount": (
            float(discount["discount_amount_gbp"].sum()) / list_amount if list_amount else None
        ),
        "quote_lines": int(discount["quote_lines"].sum()),
        "pipeline_gbp": float(pipeline["pipeline_gbp"].sum()),
        "open_opportunities": int(pipeline["opportunities"].sum()),
        "median_quote_cycle_days": (
            float(cycle["quote_cycle_days"].median()) if cycle.height else None
        ),
        "price_change_impact_gbp": float(impact["impact_gbp"].sum()),
    }


# ---------------------------------------------------------------------------
# Chart data
# ---------------------------------------------------------------------------


def win_rate_by_month(con: duckdb.DuckDBPyConnection, filters: Filters) -> pl.DataFrame:
    """Won, closed and win rate per close month."""
    sql = """
        WITH closed_deals AS (
            SELECT
                DATE_TRUNC('month', close_dates.full_date)::DATE AS month,
                opportunity.status
            FROM marts.fct_opportunity AS opportunity
            INNER JOIN marts.dim_date AS close_dates
                ON opportunity.close_date_key = close_dates.date_key
            INNER JOIN marts.dim_sales_rep AS rep
                ON opportunity.sales_rep_sk = rep.sales_rep_sk
            WHERE
                opportunity.status IN ('Won', 'Lost')
                AND opportunity.close_date_key BETWEEN $start_key AND $end_key
                AND LIST_CONTAINS($regions, rep.region)
        )

        SELECT
            month,
            COUNT(*) FILTER (WHERE status = 'Won') AS won,
            COUNT(*) AS closed,
            (COUNT(*) FILTER (WHERE status = 'Won') / COUNT(*))::DOUBLE AS win_rate
        FROM closed_deals
        GROUP BY month
        ORDER BY month
    """
    return _query(con, sql, filters)


def discount_by_month(con: duckdb.DuckDBPyConnection, filters: Filters) -> pl.DataFrame:
    """Value-weighted discount per quote month, on the latest version of each quote."""
    sql = f"""
        WITH deal_rates AS ({_DEAL_RATES}),

        latest_lines AS (
            SELECT
                DATE_TRUNC('month', quote_dates.full_date)::DATE AS month,
                deal_rates.to_gbp,
                line.list_amount,
                line.discount_amount,
                line.requires_approval
            FROM marts.fct_quote_line AS line
            INNER JOIN deal_rates
                ON line.opportunity_id = deal_rates.opportunity_id
            INNER JOIN marts.dim_date AS quote_dates
                ON line.quote_date_key = quote_dates.date_key
            INNER JOIN marts.dim_sales_rep AS rep
                ON line.sales_rep_sk = rep.sales_rep_sk
            WHERE
                line.is_latest_version
                AND line.quote_date_key BETWEEN $start_key AND $end_key
                AND LIST_CONTAINS($regions, rep.region)
        )

        SELECT
            month,
            COUNT(*) AS quote_lines,
            SUM(list_amount * to_gbp)::DOUBLE AS list_amount_gbp,
            SUM(discount_amount * to_gbp)::DOUBLE AS discount_amount_gbp,
            (SUM(discount_amount * to_gbp) / SUM(list_amount * to_gbp))::DOUBLE AS avg_discount,
            AVG(requires_approval::INTEGER)::DOUBLE AS share_needing_approval
        FROM latest_lines
        GROUP BY month
        ORDER BY month
    """
    return _query(con, sql, filters)


def pipeline_by_stage(con: duckdb.DuckDBPyConnection, filters: Filters) -> pl.DataFrame:
    """Open opportunities and their estimated GBP value, by stage, in stage order."""
    sql = """
        WITH stages AS (
            -- Every open stage, in order, so an empty stage still shows as zero.
            SELECT
                UNNEST($stages) AS stage_name,
                GENERATE_SUBSCRIPTS($stages, 1) AS stage_order
        ),

        open_deals AS (
            SELECT
                opportunity.stage_name,
                opportunity.estimated_value_gbp
            FROM marts.fct_opportunity AS opportunity
            INNER JOIN marts.dim_sales_rep AS rep
                ON opportunity.sales_rep_sk = rep.sales_rep_sk
            WHERE
                opportunity.status = 'Open'
                AND LIST_CONTAINS($regions, rep.region)
        )

        SELECT
            stages.stage_name AS stage,
            COUNT(open_deals.stage_name) AS opportunities,
            COALESCE(SUM(open_deals.estimated_value_gbp), 0)::DOUBLE AS pipeline_gbp
        FROM stages
        LEFT JOIN open_deals
            ON stages.stage_name = open_deals.stage_name
        GROUP BY stages.stage_name, stages.stage_order
        ORDER BY stages.stage_order
    """
    return _query(con, sql, filters, stages=list(OPEN_STAGES))


def quote_cycle_times(con: duckdb.DuckDBPyConnection, filters: Filters) -> pl.DataFrame:
    """One row per deal won in the period, with first-quote-to-acceptance days."""
    sql = """
        SELECT
            opportunity.opportunity_id,
            close_dates.full_date AS close_date,
            opportunity.quote_cycle_days,
            opportunity.quote_count
        FROM marts.fct_opportunity AS opportunity
        INNER JOIN marts.dim_date AS close_dates
            ON opportunity.close_date_key = close_dates.date_key
        INNER JOIN marts.dim_sales_rep AS rep
            ON opportunity.sales_rep_sk = rep.sales_rep_sk
        WHERE
            opportunity.status = 'Won'
            AND opportunity.quote_cycle_days IS NOT NULL
            AND opportunity.close_date_key BETWEEN $start_key AND $end_key
            AND LIST_CONTAINS($regions, rep.region)
        ORDER BY close_dates.full_date, opportunity.opportunity_id
    """
    return _query(con, sql, filters)


# Grain: one row per accepted quote line priced on a list price version that followed a
# price change.
_PRICED_ON_CHANGE = f"""
    WITH deal_rates AS ({_DEAL_RATES})

    SELECT
        DATE_TRUNC('month', quote_dates.full_date)::DATE AS month,
        product.product_name,
        price.price_list_name,
        price.previous_list_price,
        price.list_price,
        price.price_change_pct,
        price.valid_from::DATE AS price_effective_date,
        deal_rates.to_gbp,
        line.quantity
            * (price.list_price - price.previous_list_price)
            * (1 - line.discount_percent / 100) AS impact
    FROM marts.fct_quote_line AS line
    INNER JOIN deal_rates
        ON line.opportunity_id = deal_rates.opportunity_id
    INNER JOIN marts.dim_price AS price
        ON line.price_sk = price.price_sk
    INNER JOIN marts.dim_product AS product
        ON line.product_sk = product.product_sk
    INNER JOIN marts.dim_date AS quote_dates
        ON line.quote_date_key = quote_dates.date_key
    INNER JOIN marts.dim_sales_rep AS rep
        ON line.sales_rep_sk = rep.sales_rep_sk
    WHERE
        line.quote_status = 'Accepted'
        AND price.previous_list_price IS NOT NULL
        AND line.quote_date_key BETWEEN $start_key AND $end_key
        AND LIST_CONTAINS($regions, rep.region)
"""


def price_change_impact_by_month(con: duckdb.DuckDBPyConnection, filters: Filters) -> pl.DataFrame:
    """Net GBP gained (or lost) on accepted lines from price changes, per quote month."""
    sql = f"""
        WITH priced_on_change AS ({_PRICED_ON_CHANGE})

        SELECT
            month,
            COUNT(*) AS quote_lines,
            SUM(impact * to_gbp)::DOUBLE AS impact_gbp
        FROM priced_on_change
        GROUP BY month
        ORDER BY month
    """
    return _query(con, sql, filters)


def price_change_impact_by_product(
    con: duckdb.DuckDBPyConnection, filters: Filters, limit: int = 10
) -> pl.DataFrame:
    """The price changes with the biggest absolute impact in the period."""
    sql = f"""
        WITH priced_on_change AS ({_PRICED_ON_CHANGE})

        SELECT
            product_name,
            price_list_name,
            price_effective_date,
            previous_list_price::DOUBLE AS previous_list_price,
            list_price::DOUBLE AS list_price,
            price_change_pct::DOUBLE AS price_change_pct,
            COUNT(*) AS quote_lines,
            SUM(impact * to_gbp)::DOUBLE AS impact_gbp
        FROM priced_on_change
        GROUP BY
            product_name,
            price_list_name,
            price_effective_date,
            previous_list_price,
            list_price,
            price_change_pct
        ORDER BY ABS(SUM(impact * to_gbp)) DESC, product_name
        LIMIT {int(limit)}
    """
    return _query(con, sql, filters)


# ---------------------------------------------------------------------------
# Formatting
# ---------------------------------------------------------------------------


def format_gbp(value: float | None) -> str:
    """Compact pounds for headline figures: £5.47m, £120k, -£850."""
    if value is None:
        return "–"
    sign = "-" if round(value) < 0 else ""
    amount = abs(value)
    # Pick the unit from the rounded figure, so 999,999 shows as £1.00m, not £1000k.
    if round(amount / 1_000) >= 1_000:
        return f"{sign}£{amount / 1_000_000:.2f}m"
    if round(amount) >= 10_000:
        return f"{sign}£{amount / 1_000:.0f}k"
    return f"{sign}£{amount:,.0f}"
