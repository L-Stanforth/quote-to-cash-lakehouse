"""The data tests catch what the generator breaks, and nothing else (ADR 0007)."""

import json
from datetime import date
from pathlib import Path

import pytest

from q2c.generator import generate
from q2c.orchestration.backfill import DbtCommandError, DbtInvoker, DbtSettings, backfill
from q2c.orchestration.publish import WAREHOUSE_ENV, build_path

# The tests check each row's latest version, and a later update can repair a blanked key.
# With this seed, all four keys are still blank on at least one current row after 45 days.
SEED = 9
START = date(2025, 1, 1)
END = date(2025, 2, 14)

EXPECTED_FAILURES = {
    "not_null_stg_cpq__quote_line_product_id",
    "not_null_stg_crm__contact_account_id",
    "not_null_stg_crm__opportunity_account_id",
    "not_null_stg_crm__opportunity_contact_id",
}


def results(target: Path) -> dict[str, str]:
    """Status of every node in dbt's last command, by name."""
    run = json.loads((target / "run_results.json").read_text())
    return {result["unique_id"].split(".")[2]: result["status"] for result in run["results"]}


def test_dirty_data_fails_exactly_the_tests_it_should(tmp_path, monkeypatch) -> None:
    bronze, warehouse, target = tmp_path / "bronze", tmp_path / "w.duckdb", tmp_path / "target"
    monkeypatch.setenv("Q2C_BRONZE_PATH", str(bronze))
    generate(START, (END - START).days + 1, SEED, bronze, dirty=True)
    dbt = DbtInvoker(DbtSettings(target_path=target))

    with pytest.raises(DbtCommandError):
        backfill(START, END, dbt, warehouse=warehouse)
    assert not warehouse.exists()
    failed = {name for name, status in results(target).items() if status == "fail"}
    assert failed == EXPECTED_FAILURES

    # dbt skips whatever is downstream of a failed test. Build it anyway, in the rejected
    # copy, to show that everything else, business rules included, holds on dirty data.
    monkeypatch.setenv(WAREHOUSE_ENV, str(build_path(warehouse)))
    dbt(["run", "--quiet"])
    with pytest.raises(DbtCommandError):
        dbt(["test", "--quiet"])
    statuses = results(target)
    assert {name for name, status in statuses.items() if status != "pass"} == EXPECTED_FAILURES
    assert statuses["assert_discounts_over_20_percent_have_approval"] == "pass"
