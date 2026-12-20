"""Shared fixtures: one clean and one dirty run, generated once per test session."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from q2c.generator import generate
from q2c.ingest.schemas import SOURCE_SCHEMAS

START = date(2025, 1, 1)
DAYS = 120
SEED = 42

Rows = list[dict[str, Any]]
Tables = dict[str, Rows]


def load_tables(root: Path) -> Tables:
    """Read every bronze partition into lists of dicts, ordered by load date.

    Each row gets a ``load_date`` key (a ``date``) taken from the Hive partition folder.
    """
    tables: Tables = {}
    for system, table in SOURCE_SCHEMAS:
        rows: Rows = []
        for path in sorted((root / system / table).glob("load_date=*/*.parquet")):
            load_date = date.fromisoformat(path.parent.name.split("=", 1)[1])
            rows.extend({**row, "load_date": load_date} for row in pl.read_parquet(path).to_dicts())
        tables[f"{system}.{table}"] = rows
    return tables


@pytest.fixture(scope="session")
def tables_loader() -> Callable[[Path], Tables]:
    return load_tables


@pytest.fixture(scope="session")
def clean_tables(tmp_path_factory: pytest.TempPathFactory) -> Tables:
    root = tmp_path_factory.mktemp("clean")
    generate(START, DAYS, SEED, root)
    return load_tables(root)


@pytest.fixture(scope="session")
def dirty_tables(tmp_path_factory: pytest.TempPathFactory) -> Tables:
    root = tmp_path_factory.mktemp("dirty")
    generate(START, DAYS, SEED, root, dirty=True)
    return load_tables(root)
