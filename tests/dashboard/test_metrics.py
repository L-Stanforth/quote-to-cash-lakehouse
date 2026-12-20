"""Dashboard metrics against a tiny hand-built gold layer.

The fixture is small enough to work every expected number out by hand, which is the
point: if a metric's SQL changes meaning, these tests say so.
"""

from datetime import date
from pathlib import Path

import duckdb
import pytest
from streamlit.testing.v1 import AppTest

from q2c.dashboard import metrics
from q2c.dashboard.metrics import Filters

REPO_ROOT = Path(__file__).resolve().parents[2]
ALL_REGIONS = ("Ireland", "UK North")
JAN_FEB = Filters(start=date(2025, 1, 1), end=date(2025, 2, 28), regions=ALL_REGIONS)

GOLD_FIXTURE = """
CREATE SCHEMA marts;

CREATE TABLE marts.dim_date AS
SELECT
    CAST(STRFTIME(day, '%Y%m%d') AS INTEGER) AS date_key,
    day::DATE AS full_date
FROM RANGE(DATE '2025-01-01', DATE '2025-03-01', INTERVAL 1 DAY) AS days (day);

CREATE TABLE marts.dim_sales_rep (sales_rep_sk VARCHAR, region VARCHAR);
INSERT INTO marts.dim_sales_rep VALUES ('r1', 'UK North'), ('r2', 'Ireland'), ('-1', 'Unknown');

CREATE TABLE marts.fct_opportunity (
    opportunity_id VARCHAR, sales_rep_sk VARCHAR, created_date_key INTEGER,
    close_date_key INTEGER, status VARCHAR, stage_name VARCHAR, estimated_value DECIMAL(19, 4),
    estimated_value_gbp DECIMAL(19, 4), quote_cycle_days BIGINT, quote_count BIGINT
);
-- o3 is in EUR at 1.2 per GBP; the rest are GBP.
INSERT INTO marts.fct_opportunity VALUES
    ('o1', 'r1', 20250102, 20250110, 'Won',  'Close',   100,  100,  10,   2),
    ('o2', 'r1', 20250103, 20250120, 'Lost', 'Close',   200,  200,  NULL, 1),
    ('o3', 'r2', 20250104, 20250205, 'Won',  'Close',   360,  300,  30,   2),
    ('o4', 'r1', 20250105, -1,       'Open', 'Develop', 1000, 1000, NULL, 0),
    ('o5', 'r2', 20250106, -1,       'Open', 'Propose', 500,  500,  NULL, 1),
    ('o6', 'r1', 20250107, 20250215, 'Lost', 'Close',   50,   50,   NULL, 1);

CREATE TABLE marts.fct_opportunity_stage_history (stage_entered_date_key INTEGER);
INSERT INTO marts.fct_opportunity_stage_history VALUES (20250102), (20250214);

CREATE TABLE marts.dim_product (product_sk VARCHAR, product_name VARCHAR);
INSERT INTO marts.dim_product VALUES ('pr1', 'Widget');

CREATE TABLE marts.dim_price (
    price_sk VARCHAR, price_list_name VARCHAR, previous_list_price DECIMAL(18, 2),
    list_price DECIMAL(18, 2), price_change_pct DECIMAL(9, 2), valid_from TIMESTAMP
);
INSERT INTO marts.dim_price VALUES
    ('p1', 'Standard GBP', NULL, 100, NULL,  '2025-01-01'),
    ('p2', 'Standard GBP', 90,   100, 11.11, '2025-01-05'),
    ('p3', 'Standard EUR', 110,  100, -9.09, '2025-01-05');

CREATE TABLE marts.fct_quote_line (
    quote_line_id VARCHAR, opportunity_id VARCHAR, sales_rep_sk VARCHAR, product_sk VARCHAR,
    price_sk VARCHAR,
    quote_date_key INTEGER, quote_status VARCHAR, is_latest_version BOOLEAN,
    quantity INTEGER, discount_percent DECIMAL(5, 2), list_amount DECIMAL(18, 2),
    discount_amount DECIMAL(19, 2), net_price DECIMAL(18, 2), net_price_gbp DECIMAL(19, 4),
    requires_approval BOOLEAN
);
INSERT INTO marts.fct_quote_line VALUES
    -- GBP, accepted, priced on a 90 -> 100 rise: impact 1 x 10 x 0.8 = +8
    ('l1', 'o1', 'r1', 'pr1', 'p2', 20250110, 'Accepted', TRUE, 1, 20, 100, 20, 80, 80, FALSE),
    -- superseded version: ignored everywhere
    ('l3', 'o1', 'r1', 'pr1', 'p2', 20250111, 'Superseded', FALSE, 5, 50, 500, 250, 250, 250, TRUE),
    -- GBP, rejected, no price change
    ('l4', 'o2', 'r1', 'pr1', 'p1', 20250112, 'Rejected', TRUE, 1, 0, 100, 0, 100, 100, FALSE),
    -- EUR, accepted, on a 110 -> 100 cut: 10 x -10 x 0.75 / 1.2 = -62.5
    ('l2', 'o3', 'r2', 'pr1', 'p3', 20250205, 'Accepted', TRUE, 10, 25, 1000, 250, 750, 625, TRUE),
    -- EUR, a free line (100% off, so no net to take a rate from): still converted at 1.2
    ('l5', 'o3', 'r2', 'pr1', 'p1', 20250206, 'Accepted', TRUE, 1, 100, 100, 100, 0, 0, TRUE);
"""


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("gold") / "warehouse.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute(GOLD_FIXTURE)
    return path


@pytest.fixture()
def con(warehouse: Path):
    with metrics.connect(warehouse) as connection:
        yield connection


def test_context(con) -> None:
    assert metrics.data_starts(con) == date(2025, 1, 2)
    assert metrics.data_as_of(con) == date(2025, 2, 15)
    # Only regions with facts; the unknown member has none here.
    assert metrics.regions(con) == ["Ireland", "UK North"]


def test_win_rate_counts_closed_deals_only(con) -> None:
    frame = metrics.win_rate_by_month(con, JAN_FEB)
    assert frame["month"].to_list() == [date(2025, 1, 1), date(2025, 2, 1)]
    assert frame["won"].to_list() == [1, 1]
    assert frame["closed"].to_list() == [2, 2]


def test_region_and_date_filters(con) -> None:
    uk_north = Filters(start=date(2025, 1, 1), end=date(2025, 2, 28), regions=("UK North",))
    assert metrics.kpis(con, uk_north)["win_rate"] == pytest.approx(1 / 3)

    january = Filters(start=date(2025, 1, 1), end=date(2025, 1, 31), regions=ALL_REGIONS)
    assert metrics.kpis(con, january)["closed"] == 2


def test_discount_is_value_weighted_on_latest_versions(con) -> None:
    frame = metrics.discount_by_month(con, JAN_FEB)
    # Jan: l1 + l4 = 20 / 200. The superseded l3 (50% off) is ignored.
    # Feb: l2 + l5 = 350 / 1100 in EUR, the same ratio in GBP.
    assert frame["avg_discount"].to_list() == pytest.approx([0.10, 350 / 1100])
    assert frame["share_needing_approval"].to_list() == pytest.approx([0.0, 1.0])
    # Overall in GBP: (20 + 350 / 1.2) / (200 + 1100 / 1.2), not the simple mean of lines.
    # Treating the free EUR line as GBP (no net to take a rate from) would give 29.0%.
    expected = (20 + 350 / 1.2) / (200 + 1100 / 1.2)
    assert metrics.kpis(con, JAN_FEB)["avg_discount"] == pytest.approx(expected)


def test_pipeline_is_open_deals_by_stage_in_order(con) -> None:
    frame = metrics.pipeline_by_stage(con, JAN_FEB)
    assert frame["stage"].to_list() == list(metrics.OPEN_STAGES)
    assert frame["pipeline_gbp"].to_list() == [0, 1000, 500]
    assert frame["opportunities"].to_list() == [0, 1, 1]

    ireland = Filters(start=date(2025, 1, 1), end=date(2025, 2, 28), regions=("Ireland",))
    assert metrics.pipeline_by_stage(con, ireland)["pipeline_gbp"].to_list() == [0, 0, 500]


def test_quote_cycle_is_won_deals(con) -> None:
    frame = metrics.quote_cycle_times(con, JAN_FEB)
    assert frame["opportunity_id"].to_list() == ["o1", "o3"]
    assert metrics.kpis(con, JAN_FEB)["median_quote_cycle_days"] == 20


def test_price_change_impact(con) -> None:
    by_month = metrics.price_change_impact_by_month(con, JAN_FEB)
    assert by_month["impact_gbp"].to_list() == pytest.approx([8.0, -62.5])

    by_product = metrics.price_change_impact_by_product(con, JAN_FEB)
    # Biggest absolute impact first, and the limit is respected.
    assert by_product["price_list_name"].to_list() == ["Standard EUR", "Standard GBP"]
    assert metrics.price_change_impact_by_product(con, JAN_FEB, limit=1).height == 1
    assert metrics.kpis(con, JAN_FEB)["price_change_impact_gbp"] == pytest.approx(-54.5)


def test_empty_period_gives_empty_frames_not_errors(con) -> None:
    nothing = Filters(start=date(2025, 2, 20), end=date(2025, 2, 28), regions=ALL_REGIONS)
    kpi = metrics.kpis(con, nothing)
    assert kpi["win_rate"] is None
    assert kpi["avg_discount"] is None
    assert kpi["median_quote_cycle_days"] is None
    assert kpi["price_change_impact_gbp"] == 0


def test_unknown_rep_region_is_a_filter_option(warehouse: Path, tmp_path: Path) -> None:
    copy = tmp_path / "with_unknown.duckdb"
    copy.write_bytes(warehouse.read_bytes())
    with duckdb.connect(str(copy)) as writable:
        writable.execute(
            "UPDATE marts.fct_quote_line SET sales_rep_sk = '-1' WHERE quote_line_id = 'l4'"
        )
    with metrics.connect(copy) as con:
        assert metrics.regions(con) == ["Ireland", "UK North", "Unknown"]


def test_filters_reject_a_backwards_period() -> None:
    with pytest.raises(ValueError, match="after it ends"):
        Filters(start=date(2025, 2, 1), end=date(2025, 1, 1), regions=ALL_REGIONS)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (5_466_725.8, "£5.47m"),
        (999_999, "£1.00m"),
        (120_313.4, "£120k"),
        (9_999.6, "£10k"),
        (850, "£850"),
        (-54.5, "-£54"),
        (-0.4, "£0"),
        (None, "–"),
    ],
)
def test_format_gbp(value: float | None, expected: str) -> None:
    assert metrics.format_gbp(value) == expected


def _app(monkeypatch: pytest.MonkeyPatch, warehouse: Path) -> AppTest:
    monkeypatch.setenv("Q2C_WAREHOUSE_PATH", str(warehouse))
    app = AppTest.from_file(str(REPO_ROOT / "dashboard" / "app.py"), default_timeout=60)
    return app.run()


def test_app_renders_headline_figures(monkeypatch: pytest.MonkeyPatch, warehouse: Path) -> None:
    app = _app(monkeypatch, warehouse)
    assert not app.exception
    tiles = {metric.label: metric.value for metric in app.metric}
    assert tiles == {
        "Win rate": "50.0%",
        "Average discount": "27.9%",
        "Open pipeline": "£1,500",
        "Median quote cycle": "20 days",
        "Price change impact": "-£54",
    }


def test_app_follows_the_region_filter(monkeypatch: pytest.MonkeyPatch, warehouse: Path) -> None:
    app = _app(monkeypatch, warehouse)
    app.multiselect[0].set_value(["UK North"]).run()
    assert not app.exception
    tiles = {metric.label: metric.value for metric in app.metric}
    assert tiles["Win rate"] == "33.3%"
    assert tiles["Open pipeline"] == "£1,000"


def test_app_explains_a_missing_warehouse(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    app = _app(monkeypatch, tmp_path / "missing.duckdb")
    assert not app.exception
    assert "No warehouse at" in app.error[0].value
