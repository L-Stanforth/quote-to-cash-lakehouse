"""Determinism, the prefix property and idempotent reruns."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest

from q2c.generator import generate
from q2c.ingest.bronze import partition_dir
from q2c.ingest.schemas import SOURCE_SCHEMAS

START = date(2025, 1, 1)
Tables = dict[str, list[dict[str, Any]]]


def _upto(tables: Tables, last_day: date) -> Tables:
    return {
        name: [row for row in rows if row["load_date"] <= last_day] for name, rows in tables.items()
    }


@pytest.mark.parametrize("dirty", [False, True])
def test_same_arguments_give_identical_data(
    tmp_path: Path, tables_loader: Callable[[Path], Tables], dirty: bool
) -> None:
    generate(START, 25, 7, tmp_path / "a", dirty=dirty)
    generate(START, 25, 7, tmp_path / "b", dirty=dirty)
    assert tables_loader(tmp_path / "a") == tables_loader(tmp_path / "b")


def test_different_seeds_differ(tmp_path: Path, tables_loader: Callable[[Path], Tables]) -> None:
    generate(START, 10, 1, tmp_path / "a")
    generate(START, 10, 2, tmp_path / "b")
    assert tables_loader(tmp_path / "a") != tables_loader(tmp_path / "b")


@pytest.mark.parametrize("dirty", [False, True])
def test_a_days_partition_does_not_depend_on_total_days(
    tmp_path: Path, tables_loader: Callable[[Path], Tables], dirty: bool
) -> None:
    generate(START, 10, 42, tmp_path / "short", dirty=dirty)
    generate(START, 30, 42, tmp_path / "long", dirty=dirty)
    short = tables_loader(tmp_path / "short")
    long = _upto(tables_loader(tmp_path / "long"), START + timedelta(days=9))
    assert short == long


def test_rerun_with_write_from_replaces_partitions_without_duplicates(
    tmp_path: Path, tables_loader: Callable[[Path], Tables]
) -> None:
    generate(START, 30, 42, tmp_path)
    before = tables_loader(tmp_path)

    # Regenerate only the back half over the top of the existing data.
    generate(START, 30, 42, tmp_path, write_from=START + timedelta(days=15))
    assert tables_loader(tmp_path) == before


def test_write_from_restores_a_deleted_partition_and_leaves_earlier_ones(
    tmp_path: Path, tables_loader: Callable[[Path], Tables]
) -> None:
    generate(START, 30, 42, tmp_path)
    before = tables_loader(tmp_path)

    # Simulate a lost day by wiping every table's partition for one working day.
    lost = date(2025, 1, 20)
    for system, table in SOURCE_SCHEMAS:
        for file in partition_dir(tmp_path, system, table, lost).glob("*.parquet"):
            file.unlink()
    assert tables_loader(tmp_path) != before

    generate(START, 30, 42, tmp_path, write_from=lost)
    assert tables_loader(tmp_path) == before


def test_write_from_only_writes_requested_dates(tmp_path: Path) -> None:
    summary = generate(START, 20, 42, tmp_path, write_from=date(2025, 1, 15))
    folders = {p.name for p in tmp_path.glob("*/*/load_date=*")}
    assert folders
    assert all(name >= "load_date=2025-01-15" for name in folders)
    assert summary.write_from == date(2025, 1, 15)


def test_invalid_arguments_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        generate(START, 0, 42, tmp_path)
    with pytest.raises(ValueError):
        generate(START, 5, 42, tmp_path, write_from=date(2025, 3, 1))
