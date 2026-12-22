"""Quote-to-cash dashboard.

Run with ``uv run streamlit run dashboard/app.py``. It reads the gold star schema in
the DuckDB warehouse, read-only. Every number comes from ``q2c.dashboard.metrics``;
this file only lays things out and draws them.
"""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path

import altair as alt
import duckdb
import polars as pl
import streamlit as st

from q2c.dashboard import metrics
from q2c.dashboard.metrics import APPROVAL_THRESHOLD_PCT, Filters, format_gbp

# Categorical slot 1 and the diverging poles from my chart palette. Text and axes keep
# Streamlit's own theme colours, so the charts follow light and dark mode.
BLUE = "#257de0"
RED = "#ec4647"
NEUTRAL = "#8c8c8c"

CACHE_SECONDS = 300

logger = logging.getLogger(__name__)

st.set_page_config(page_title="Quote-to-cash dashboard", page_icon="📈", layout="wide")


# ---------------------------------------------------------------------------
# Data access: short-lived read-only connections, cached results
# ---------------------------------------------------------------------------


class WarehouseUnavailable(Exception):
    """The warehouse is missing, unbuilt or locked by another process."""


def _with_connection(warehouse: str, fn, *args):
    path = Path(warehouse)
    if not path.exists():
        raise WarehouseUnavailable(
            f"No warehouse at `{path}`. Build it first, for example:\n\n"
            "```\nuv run q2c-generate --start 2025-01-01 --days 365 --seed 42\n"
            "uv run q2c-backfill --start 2025-01-01 --end 2025-12-31 --fresh\n```"
        )
    try:
        # Open and close per query: the pipeline publishes by replacing the file
        # (ADR 0013), and a connection held open here would keep reading the old one.
        with metrics.connect(path) as con:
            return fn(con, *args)
    except duckdb.IOException as error:
        raise WarehouseUnavailable(
            "The warehouse is locked, probably by a direct dbt run. Try again in a minute."
        ) from error
    except duckdb.CatalogException as error:
        raise WarehouseUnavailable(
            f"The gold tables aren't built yet ({error}). Run the pipeline first."
        ) from error
    except duckdb.Error as error:
        logger.exception("Dashboard query %s failed", getattr(fn, "__name__", fn))
        raise WarehouseUnavailable(
            "A warehouse query failed. The details are in the server log."
        ) from error


# The warehouse path and its modified time are arguments, so they're part of the cache
# key: a different file, or a rebuild of the same one, never serves stale results.
@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_context(warehouse: str, version: float) -> tuple[date | None, date | None, list[str]]:
    return (
        _with_connection(warehouse, metrics.data_starts),
        _with_connection(warehouse, metrics.data_as_of),
        _with_connection(warehouse, metrics.regions),
    )


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load(warehouse: str, version: float, metric: str, filters: Filters):
    return _with_connection(warehouse, getattr(metrics, metric), filters)


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

MONTH_AXIS = alt.Axis(format="%b %y", title=None, labelAngle=0)
MONTH_TOOLTIP = alt.Tooltip("month:T", title="Month", format="%B %Y")


def gbp_label(field: str = "datum.value") -> str:
    """Vega expression for compact pounds (£1.2m, £350k) on axes and labels."""
    size = f"abs({field})"
    return (
        f"({field} < 0 ? '-' : '') + '£' + ({size} >= 1e6 ? format({size} / 1e6, '.1f') + 'm'"
        f" : {size} >= 1e3 ? format({size} / 1e3, ',.0f') + 'k' : format({size}, ',.0f'))"
    )


def line_with_points(
    frame: pl.DataFrame,
    field: str,
    title: str,
    tooltip: list,
    y_domain: list[float] | None = None,
) -> alt.LayerChart:
    """A 2px line with markers and a hover crosshair that snaps to the nearest month.

    Every layer carries the same tooltip, so whichever one is under the pointer (the
    crosshair has the biggest hit area) shows the formatted values and counts.
    """
    scale = alt.Scale(domain=y_domain) if y_domain else alt.Undefined
    base = alt.Chart(frame).encode(
        x=alt.X("month:T", axis=MONTH_AXIS),
        y=alt.Y(f"{field}:Q", title=title, axis=alt.Axis(format="%"), scale=scale),
        tooltip=tooltip,
    )
    hover = alt.selection_point(on="pointerover", nearest=True, fields=["month"], empty=False)
    line = base.mark_line(strokeWidth=2, color=BLUE)
    points = base.mark_point(filled=True, size=70, color=BLUE).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0.6)),
    )
    crosshair = (
        base.mark_rule(color=NEUTRAL, strokeDash=[3, 3])
        .encode(opacity=alt.condition(hover, alt.value(0.8), alt.value(0)))
        .add_params(hover)
    )
    return line + points + crosshair


def win_rate_chart(frame: pl.DataFrame) -> alt.Chart:
    return line_with_points(
        frame,
        "win_rate",
        "Win rate",
        [
            MONTH_TOOLTIP,
            alt.Tooltip("win_rate:Q", title="Win rate", format=".1%"),
            alt.Tooltip("won:Q", title="Won"),
            alt.Tooltip("closed:Q", title="Closed"),
        ],
    ).properties(height=280)


def discount_chart(frame: pl.DataFrame) -> alt.Chart:
    threshold = APPROVAL_THRESHOLD_PCT / 100
    top = max(threshold * 1.25, float(frame["avg_discount"].max() or 0) * 1.1)
    lines = line_with_points(
        frame,
        "avg_discount",
        "Average discount",
        [
            MONTH_TOOLTIP,
            alt.Tooltip("avg_discount:Q", title="Average discount", format=".1%"),
            alt.Tooltip(
                "share_needing_approval:Q", title="Lines on quotes needing approval", format=".0%"
            ),
            alt.Tooltip("quote_lines:Q", title="Quote lines"),
        ],
        y_domain=[0, top],
    )
    rule_data = pl.DataFrame(
        {"threshold": [threshold], "label": [f"Approval needed above {APPROVAL_THRESHOLD_PCT}%"]}
    )
    rule = alt.Chart(rule_data).mark_rule(color=NEUTRAL, strokeDash=[4, 4]).encode(y="threshold:Q")
    label = (
        alt.Chart(rule_data)
        .mark_text(align="left", dx=4, dy=-8, color=NEUTRAL)
        .encode(y="threshold:Q", x=alt.value(0), text="label:N")
    )
    return (lines + rule + label).properties(height=280)


def pipeline_chart(frame: pl.DataFrame) -> alt.Chart:
    base = alt.Chart(frame).encode(
        y=alt.Y("stage:N", sort=list(metrics.OPEN_STAGES), title=None),
        x=alt.X(
            "pipeline_gbp:Q", title="Estimated value (GBP)", axis=alt.Axis(labelExpr=gbp_label())
        ),
        tooltip=[
            alt.Tooltip("stage:N", title="Stage"),
            alt.Tooltip("pipeline_gbp:Q", title="Estimated value (£)", format=",.0f"),
            alt.Tooltip("opportunities:Q", title="Open opportunities"),
        ],
    )
    # No value labels at the bar ends: Altair draws mark text black whatever the app theme,
    # so they vanish in dark mode. The £ axis, tooltip and "Show data" table carry values.
    bars = base.mark_bar(color=BLUE, cornerRadiusEnd=4, height={"band": 0.6})
    return bars.properties(height=280)


def cycle_chart(frame: pl.DataFrame) -> alt.Chart:
    bars = (
        alt.Chart(frame)
        .mark_bar(color=BLUE, cornerRadiusTopLeft=4, cornerRadiusTopRight=4, binSpacing=2)
        .encode(
            x=alt.X(
                "quote_cycle_days:Q",
                bin=alt.Bin(step=7),
                title="Days from first quote to acceptance",
            ),
            y=alt.Y("count():Q", title="Won deals"),
            tooltip=[
                alt.Tooltip("quote_cycle_days:Q", bin=alt.Bin(step=7), title="Days"),
                alt.Tooltip("count():Q", title="Won deals"),
            ],
        )
    )
    median = float(frame["quote_cycle_days"].median())
    rule_data = pl.DataFrame({"median": [median], "label": [f"Median {median:.0f} days"]})
    rule = (
        alt.Chart(rule_data)
        .mark_rule(color=NEUTRAL, strokeDash=[4, 4], strokeWidth=2)
        .encode(x="median:Q")
    )
    label = (
        alt.Chart(rule_data)
        .mark_text(align="left", dx=6, y=8, color=NEUTRAL)
        .encode(x="median:Q", text="label:N")
    )
    return (bars + rule + label).properties(height=280)


def impact_chart(frame: pl.DataFrame) -> alt.Chart:
    data = frame.with_columns(
        pl.when(pl.col("impact_gbp") >= 0)
        .then(pl.lit("Price rise"))
        .otherwise(pl.lit("Price cut"))
        .alias("direction")
    )
    bars = (
        alt.Chart(data)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            # Months as bands, so each bar sits centred on its own label.
            x=alt.X("yearmonth(month):O", axis=MONTH_AXIS),
            y=alt.Y(
                "impact_gbp:Q",
                title="Net revenue impact (GBP)",
                axis=alt.Axis(labelExpr=gbp_label()),
            ),
            color=alt.Color(
                "direction:N",
                scale=alt.Scale(domain=["Price rise", "Price cut"], range=[BLUE, RED]),
                legend=alt.Legend(title=None, orient="top"),
            ),
            tooltip=[
                MONTH_TOOLTIP,
                alt.Tooltip("impact_gbp:Q", title="Impact (£)", format=",.0f"),
                alt.Tooltip("quote_lines:Q", title="Accepted lines on a changed price"),
            ],
        )
    )
    zero = alt.Chart(pl.DataFrame({"zero": [0]})).mark_rule(color=NEUTRAL).encode(y="zero:Q")
    return (bars + zero).properties(height=280)


# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------


def chart_card(
    title: str, caption: str, chart: alt.Chart, table: pl.DataFrame, empty: bool
) -> None:
    with st.container(border=True):
        st.subheader(title)
        st.caption(caption)
        if empty:
            st.info("No data for these filters.")
            return
        st.altair_chart(chart, width="stretch")
        with st.expander("Show data"):
            st.dataframe(table, hide_index=True, width="stretch")


def main() -> None:
    try:
        path = metrics.warehouse_path()
        warehouse, version = str(path), path.stat().st_mtime if path.exists() else 0.0
        first_day, as_of, region_options = load_context(warehouse, version)
    except WarehouseUnavailable as error:
        st.title("Quote-to-cash dashboard")
        st.error(str(error))
        st.stop()

    if first_day is None or as_of is None:
        st.title("Quote-to-cash dashboard")
        st.warning("The gold tables are empty. Run the pipeline first.")
        st.stop()

    st.title("Quote-to-cash dashboard")
    st.caption(
        f"Synthetic CRM and CPQ data, read from the gold star schema. "
        f"Data as at {as_of:%d/%m/%Y}. Values in GBP."
    )

    # Filters sit in one row above everything they affect.
    date_col, region_col = st.columns([2, 3])
    picked = date_col.date_input(
        "Period",
        value=(first_day, as_of),
        min_value=first_day,
        max_value=as_of,
        format="DD/MM/YYYY",
    )
    chosen_regions = region_col.multiselect("Sales region", region_options, default=region_options)

    if not isinstance(picked, tuple) or len(picked) != 2:
        st.info("Pick an end date for the period.")
        st.stop()
    if not chosen_regions:
        st.info("Pick at least one sales region.")
        st.stop()

    filters = Filters(start=picked[0], end=picked[1], regions=tuple(sorted(chosen_regions)))

    try:
        kpi = load(warehouse, version, "kpis", filters)
        win = load(warehouse, version, "win_rate_by_month", filters)
        discount = load(warehouse, version, "discount_by_month", filters)
        pipeline = load(warehouse, version, "pipeline_by_stage", filters)
        cycle = load(warehouse, version, "quote_cycle_times", filters)
        impact = load(warehouse, version, "price_change_impact_by_month", filters)
        top_changes = load(warehouse, version, "price_change_impact_by_product", filters)
    except WarehouseUnavailable as error:
        st.error(str(error))
        st.stop()

    tiles = st.columns(5)
    tiles[0].metric(
        "Win rate",
        "–" if kpi["win_rate"] is None else f"{kpi['win_rate']:.1%}",
        help=f"Won ÷ closed (won + lost) for deals closed in the period: "
        f"{kpi['won']} of {kpi['closed']}.",
    )
    tiles[1].metric(
        "Average discount",
        "–" if kpi["avg_discount"] is None else f"{kpi['avg_discount']:.1%}",
        help="Value-weighted: total discount ÷ total list value, on the latest version of "
        f"each quote raised in the period ({kpi['quote_lines']:,} lines).",
    )
    tiles[2].metric(
        "Open pipeline",
        format_gbp(kpi["pipeline_gbp"]),
        help=f"Estimated value of the {kpi['open_opportunities']} opportunities open on "
        f"{as_of:%d/%m/%Y}. Unweighted, and not affected by the period.",
    )
    tiles[3].metric(
        "Median quote cycle",
        "–"
        if kpi["median_quote_cycle_days"] is None
        else f"{kpi['median_quote_cycle_days']:.0f} days",
        help="Days from first quote to accepted quote, for deals won in the period.",
    )
    tiles[4].metric(
        "Price change impact",
        format_gbp(kpi["price_change_impact_gbp"]),
        help="Extra net revenue on accepted quote lines priced after a list price change, "
        "compared with the price before the change. Price cuts count as negative.",
    )

    left, right = st.columns(2)
    with left:
        chart_card(
            "Win rate by month",
            "Closed deals only, by close month. Hover a point for the counts.",
            win_rate_chart(win) if win.height else None,
            win,
            win.height == 0,
        )
        chart_card(
            "Average discount by month",
            "Latest quote versions, weighted by list value, by quote month.",
            discount_chart(discount) if discount.height else None,
            discount,
            discount.height == 0,
        )
        chart_card(
            "Price change impact by month",
            "Net revenue gained or lost on accepted lines because of list price changes.",
            impact_chart(impact) if impact.height else None,
            impact,
            impact.height == 0,
        )
    with right:
        chart_card(
            "Open pipeline by stage",
            f"Opportunities still open on {as_of:%d/%m/%Y}, at estimated value.",
            pipeline_chart(pipeline),
            pipeline,
            pipeline["opportunities"].sum() == 0,
        )
        chart_card(
            "Quote cycle time",
            "Won deals in the period, in one-week bins.",
            cycle_chart(cycle) if cycle.height else None,
            cycle,
            cycle.height == 0,
        )
        with st.container(border=True):
            st.subheader("Biggest price change impacts")
            st.caption("The list price changes that moved accepted revenue most in the period.")
            if top_changes.height == 0:
                st.info("No data for these filters.")
            else:
                st.dataframe(
                    top_changes,
                    hide_index=True,
                    width="stretch",
                    # Impact first after the product, so it's never the column cut off.
                    column_order=[
                        "product_name",
                        "impact_gbp",
                        "price_change_pct",
                        "price_list_name",
                        "price_effective_date",
                        "previous_list_price",
                        "list_price",
                        "quote_lines",
                    ],
                    column_config={
                        "product_name": "Product",
                        "price_list_name": "Price list",
                        "price_effective_date": st.column_config.DateColumn(
                            "Effective", format="DD/MM/YYYY"
                        ),
                        "previous_list_price": st.column_config.NumberColumn(
                            "Old price", format="%.2f"
                        ),
                        "list_price": st.column_config.NumberColumn("New price", format="%.2f"),
                        "price_change_pct": st.column_config.NumberColumn(
                            "Change", format="%.1f%%"
                        ),
                        "quote_lines": "Accepted lines",
                        "impact_gbp": st.column_config.NumberColumn("Impact (£)", format="%,.0f"),
                    },
                )


main()
