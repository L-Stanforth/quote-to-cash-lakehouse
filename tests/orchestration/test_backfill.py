"""Unit tests for the daily replay runner (dbt itself is faked out)."""

import os
from datetime import date
from pathlib import Path

import duckdb
import pytest

from q2c.orchestration.backfill import (
    SNAPSHOT_SELECTION,
    DbtCommandError,
    DbtSettings,
    as_of_vars,
    backfill,
    daterange,
    main,
)


class FakeInvoke:
    """Records dbt commands instead of running them, and writes a row as dbt would."""

    def __init__(self, fail_on: int | None = None) -> None:
        self.calls: list[list[str]] = []
        self.fail_on = fail_on

    def __call__(self, args: list[str]) -> None:
        self.calls.append(args)
        if self.fail_on is not None and len(self.calls) == self.fail_on:
            raise DbtCommandError("boom")
        write(Path(os.environ["Q2C_WAREHOUSE_PATH"]), "dbt")


def test_daterange_is_inclusive() -> None:
    days = list(daterange(date(2025, 1, 30), date(2025, 2, 2)))
    assert days == [date(2025, 1, 30), date(2025, 1, 31), date(2025, 2, 1), date(2025, 2, 2)]


def test_daterange_rejects_reversed_range() -> None:
    with pytest.raises(ValueError):
        list(daterange(date(2025, 1, 2), date(2025, 1, 1)))


def test_as_of_vars_format() -> None:
    assert as_of_vars(date(2025, 3, 31)) == "{as_of_date: '2025-03-31'}"


def test_backfill_snapshots_each_day_in_order_then_builds(tmp_path) -> None:
    invoke = FakeInvoke()
    summary = backfill(date(2025, 1, 1), date(2025, 1, 3), invoke, warehouse=tmp_path / "w.duckdb")

    assert summary.days == 3
    snapshot_calls, final = invoke.calls[:-1], invoke.calls[-1]
    assert [call[call.index("--vars") + 1] for call in snapshot_calls] == [
        "{as_of_date: '2025-01-01'}",
        "{as_of_date: '2025-01-02'}",
        "{as_of_date: '2025-01-03'}",
    ]
    for call in snapshot_calls:
        assert call[0] == "build"
        assert all(selector in call for selector in SNAPSHOT_SELECTION)
        assert "resource_type:test" in call
    assert final == ["build", "--vars", "{as_of_date: '2025-01-03'}"]


def write(warehouse: Path, note: str) -> None:
    with duckdb.connect(str(warehouse)) as con:
        con.execute("CREATE TABLE IF NOT EXISTS notes (note VARCHAR)")
        con.execute("INSERT INTO notes VALUES (?)", [note])


def notes(warehouse: Path) -> list[str]:
    with duckdb.connect(str(warehouse), read_only=True) as con:
        return [row[0] for row in con.sql("SELECT note FROM notes ORDER BY rowid").fetchall()]


def test_fresh_starts_from_an_empty_warehouse(tmp_path) -> None:
    warehouse = tmp_path / "w.duckdb"
    write(warehouse, "old")
    backfill(date(2025, 1, 1), date(2025, 1, 1), FakeInvoke(), fresh=True, warehouse=warehouse)
    assert notes(warehouse) == ["dbt", "dbt"]  # one snapshot, one final build


def test_without_fresh_the_build_continues_from_the_warehouse(tmp_path) -> None:
    warehouse = tmp_path / "w.duckdb"
    write(warehouse, "old")
    backfill(date(2025, 1, 1), date(2025, 1, 1), FakeInvoke(), warehouse=warehouse)
    assert notes(warehouse) == ["old", "dbt", "dbt"]


def test_failure_stops_the_replay_and_keeps_the_warehouse(tmp_path) -> None:
    invoke = FakeInvoke(fail_on=2)
    warehouse = tmp_path / "w.duckdb"
    write(warehouse, "old")
    with pytest.raises(DbtCommandError):
        backfill(date(2025, 1, 1), date(2025, 1, 5), invoke, fresh=True, warehouse=warehouse)
    assert len(invoke.calls) == 2
    assert notes(warehouse) == ["old"]  # even with --fresh, a failure costs nothing


def test_settings_base_args_include_target_path_only_when_set(tmp_path) -> None:
    assert "--target-path" not in DbtSettings().base_args()
    args = DbtSettings(target_path=tmp_path).base_args()
    assert args[args.index("--target-path") + 1] == str(tmp_path)


def test_cli_rejects_reversed_dates() -> None:
    assert main(["--start", "2025-01-02", "--end", "2025-01-01"]) == 1


def test_pin_data_paths_resolves_relative_paths_against_root(tmp_path, monkeypatch) -> None:
    from q2c.orchestration.backfill import pin_data_paths

    monkeypatch.setenv("Q2C_WAREHOUSE_PATH", "data/w.duckdb")
    monkeypatch.delenv("Q2C_BRONZE_PATH", raising=False)
    pinned = pin_data_paths(root=tmp_path)
    assert pinned["Q2C_WAREHOUSE_PATH"] == tmp_path / "data" / "w.duckdb"
    assert pinned["Q2C_BRONZE_PATH"] == tmp_path / "data" / "bronze"
    # Exported, so the dbt profile and sources see the same absolute paths.
    import os

    assert os.environ["Q2C_WAREHOUSE_PATH"] == str(tmp_path / "data" / "w.duckdb")


def test_pin_data_paths_keeps_absolute_paths(tmp_path, monkeypatch) -> None:
    from q2c.orchestration.backfill import pin_data_paths

    absolute = tmp_path / "elsewhere" / "w.duckdb"
    monkeypatch.setenv("Q2C_WAREHOUSE_PATH", str(absolute))
    assert pin_data_paths(root=tmp_path / "root")["Q2C_WAREHOUSE_PATH"] == absolute
