"""Public entry point: replay the simulation and write bronze partitions."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pyarrow as pa

from q2c.generator.dirty import DirtyInjector
from q2c.generator.simulation import Row, Simulation
from q2c.ingest.bronze import write_partition
from q2c.ingest.schemas import SOURCE_SCHEMAS

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GenerationSummary:
    """What a ``generate`` call wrote."""

    start: date
    end: date
    write_from: date
    seed: int
    dirty: bool
    rows_written: dict[str, int]  # "system.table" -> rows across all partitions written
    partitions_written: int

    @property
    def total_rows(self) -> int:
        """Rows written across every table."""
        return sum(self.rows_written.values())


def _to_frame(rows: list[Row], system: str, table: str) -> pl.DataFrame:
    """Build a Polars frame with the exact contract types (Decimal money, UTC timestamps)."""
    arrow = pa.Table.from_pylist(rows, schema=SOURCE_SCHEMAS[(system, table)])
    frame = pl.from_arrow(arrow)
    if not isinstance(frame, pl.DataFrame):
        raise TypeError(f"Expected a DataFrame for {system}.{table}, got {type(frame).__name__}")
    return frame


def generate(
    start: date,
    days: int,
    seed: int,
    output: Path,
    dirty: bool = False,
    write_from: date | None = None,
) -> GenerationSummary:
    """Simulate ``days`` days from ``start`` and write bronze partitions to ``output``.

    The simulation always replays from ``start`` so state never has to be persisted;
    partitions are only written for days on or after ``write_from``. That is what makes
    regenerating a single day idempotent: same seed, same replay, same partition.
    """
    if days < 1:
        raise ValueError("days must be at least 1")
    write_from = write_from or start
    end = start + timedelta(days=days - 1)
    if not start <= write_from <= end:
        raise ValueError(f"write_from {write_from} must fall between {start} and {end}")

    simulation = Simulation(start, seed)
    injector = DirtyInjector(seed) if dirty else None
    counts = {f"{system}.{table}": 0 for system, table in SOURCE_SCHEMAS}
    partitions = 0

    for offset in range(days):
        day = start + timedelta(days=offset)
        batch = simulation.step(day)
        if injector is not None:
            batch = injector.apply(day, batch)
        if day < write_from:
            continue
        for (system, table), rows in batch.items():
            # Empty days still go through the writer so a stale partition gets cleared.
            frame = _to_frame(rows, system, table)
            written = write_partition(frame, output, system, table, day, seed)
            counts[f"{system}.{table}"] += len(rows)
            if written is not None:
                partitions += 1
    logger.info("Wrote %d partitions to %s", partitions, output)

    return GenerationSummary(
        start=start,
        end=end,
        write_from=write_from,
        seed=seed,
        dirty=dirty,
        rows_written=counts,
        partitions_written=partitions,
    )
