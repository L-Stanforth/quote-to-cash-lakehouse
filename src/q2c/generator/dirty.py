"""Deliberate data-quality problems for ``--dirty`` mode.

Bronze is raw, so real extracts arrive with problems. I inject a known, documented rate
of each so the dbt tests in later milestones can prove they catch them.

``DIRTY_RATES`` (probability applied per emitted row, per issue):

``duplicate_rows`` (2%)
    The row appears twice, identical, in the same partition.
``null_foreign_keys`` (1%)
    One of ``quote_line.productId``, ``contact.parentcustomerid``,
    ``opportunity.customerid`` or ``opportunity.parentcontactid`` is blanked.
``late_arriving`` (1%)
    The row is held back and lands in a partition 1-3 days later, keeping its original
    modified timestamp. So a newer version of an entity can be loaded *before* an older
    one, and downstream dedupe has to order by modified timestamp, not by load date.
    Rows still held back when the run ends are never emitted.
``inconsistent_casing`` (3%)
    One text column is upper- or lower-cased: statuses (``ACCEPTED``, ``submitted``),
    ``stepname``, ``currency``, email addresses and country names.

The injector has its own RNG stream, seeded from the run seed but separate from the
simulation's. The simulation never sees it, so the underlying clean data is identical
with and without ``--dirty``. It is still deterministic for a given seed.
"""

from __future__ import annotations

import random
from datetime import date, timedelta
from typing import Any

from q2c.generator.simulation import Row, TableKey
from q2c.ingest.schemas import SOURCE_SCHEMAS

DIRTY_RATES: dict[str, float] = {
    "duplicate_rows": 0.02,
    "null_foreign_keys": 0.01,
    "late_arriving": 0.01,
    "inconsistent_casing": 0.03,
}

LATE_DAYS = (1, 3)

NULLABLE_FOREIGN_KEYS: dict[TableKey, list[str]] = {
    ("cpq", "quote_line"): ["productId"],
    ("crm", "contact"): ["parentcustomerid"],
    ("crm", "opportunity"): ["customerid", "parentcontactid"],
}

CASING_COLUMNS: dict[TableKey, list[str]] = {
    ("crm", "opportunity"): ["stepname"],
    ("crm", "contact"): ["emailaddress1"],
    ("crm", "systemuser"): ["internalemailaddress"],
    ("crm", "account"): ["address1_country"],
    ("cpq", "price_list"): ["currency"],
    ("cpq", "quote"): ["status"],
    ("cpq", "quote_approval"): ["decision"],
}

_SEED_OFFSET = 1_000_003


class DirtyInjector:
    """Applies the issues in ``DIRTY_RATES`` to each day's batch."""

    def __init__(self, seed: int, rates: dict[str, float] | None = None) -> None:
        self.rng = random.Random(seed + _SEED_OFFSET)
        self.rates = DIRTY_RATES if rates is None else rates
        self._late: dict[date, list[tuple[TableKey, Row]]] = {}

    def apply(self, day: date, tables: dict[TableKey, list[Row]]) -> dict[TableKey, list[Row]]:
        """Return a dirtied copy of the day's batch (the input is left untouched)."""
        arrivals: dict[TableKey, list[Row]] = {key: [] for key in SOURCE_SCHEMAS}
        for key, row in self._late.pop(day, []):
            arrivals[key].append(row)

        result: dict[TableKey, list[Row]] = {}
        for key in SOURCE_SCHEMAS:
            kept: list[Row] = []
            for original in tables.get(key, []):
                row = dict(original)
                self._null_foreign_key(key, row)
                self._break_casing(key, row)
                if self.rng.random() < self.rates["late_arriving"]:
                    delay = self.rng.randint(*LATE_DAYS)
                    self._late.setdefault(day + timedelta(days=delay), []).append((key, row))
                else:
                    kept.append(row)
            batch = kept + arrivals[key]
            result[key] = self._duplicate(batch)
        return result

    def _null_foreign_key(self, key: TableKey, row: Row) -> None:
        columns = NULLABLE_FOREIGN_KEYS.get(key)
        if columns and self.rng.random() < self.rates["null_foreign_keys"]:
            row[self.rng.choice(columns)] = None

    def _break_casing(self, key: TableKey, row: Row) -> None:
        columns = CASING_COLUMNS.get(key)
        if not columns or self.rng.random() >= self.rates["inconsistent_casing"]:
            return
        column = self.rng.choice(columns)
        value: Any = row[column]
        if isinstance(value, str):
            row[column] = value.upper() if self.rng.random() < 0.5 else value.lower()

    def _duplicate(self, rows: list[Row]) -> list[Row]:
        out: list[Row] = []
        for row in rows:
            out.append(row)
            if self.rng.random() < self.rates["duplicate_rows"]:
                out.append(dict(row))
        return out
