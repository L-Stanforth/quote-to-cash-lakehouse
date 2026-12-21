"""Write daily batches to the bronze layer.

Layout: ``<root>/<system>/<table>/load_date=YYYY-MM-DD/part-0.parquet``
(Hive-style partitioning, so DuckDB and Spark both read ``load_date`` as a column).

Writes are idempotent: writing the same table and load date again replaces that
partition rather than appending to it, so rerunning a day never creates duplicates.
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, date, datetime, time
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from q2c.ingest.schemas import SOURCE_SCHEMAS, bronze_schema

logger = logging.getLogger(__name__)

# Fixed namespace so batch IDs are deterministic for a given seed and load date.
_BATCH_NAMESPACE = uuid.UUID("6f1c2b0e-5d4a-4e2b-9c1a-7b3e8f0d2a61")

# Simulated time the nightly extract lands. I derive _loaded_at from the load date
# instead of the wall clock so that reruns produce identical files.
LOAD_TIME_UTC = time(23, 0)

PARTITION_FILE = "part-0.parquet"


class BronzeContractError(ValueError):
    """Raised when a batch doesn't match the bronze schema contract."""


def batch_id(load_date: date, seed: int) -> str:
    """Deterministic batch ID for one daily run of the generator."""
    return str(uuid.uuid5(_BATCH_NAMESPACE, f"q2c:{seed}:{load_date.isoformat()}"))


def loaded_at(load_date: date) -> datetime:
    """Simulated ingestion timestamp for a load date (UTC)."""
    return datetime.combine(load_date, LOAD_TIME_UTC, tzinfo=UTC)


def partition_dir(root: Path, system: str, table: str, load_date: date) -> Path:
    """Folder holding one day's partition of a bronze table."""
    return root / system / table / f"load_date={load_date.isoformat()}"


def conform(data: pl.DataFrame | pa.Table, system: str, table: str) -> pa.Table:
    """Check a batch against the contract and cast it to the exact source schema.

    Column order doesn't matter, but the set of columns must match exactly: a missing
    or unexpected column is a contract break, not something to paper over.
    """
    if (system, table) not in SOURCE_SCHEMAS:
        raise BronzeContractError(f"Unknown bronze table {system}.{table}")
    schema = SOURCE_SCHEMAS[(system, table)]
    arrow = data.to_arrow() if isinstance(data, pl.DataFrame) else data

    expected, actual = set(schema.names), set(arrow.column_names)
    if expected != actual:
        raise BronzeContractError(
            f"{system}.{table}: missing={sorted(expected - actual)} "
            f"unexpected={sorted(actual - expected)}"
        )
    try:
        return arrow.select(schema.names).cast(schema, safe=True)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
        raise BronzeContractError(f"{system}.{table}: cannot cast to contract: {exc}") from exc


def write_partition(
    data: pl.DataFrame | pa.Table,
    root: Path,
    system: str,
    table: str,
    load_date: date,
    seed: int,
) -> Path:
    """Write one table's rows for one load date, replacing any existing partition.

    Adds the ``_loaded_at`` and ``_batch_id`` metadata columns and returns the file
    written. An empty batch still writes a zero-row file carrying the full schema.
    Like an empty nightly extract, it says "I ran, nothing changed", and it means
    readers globbing a table always find at least one file with the right columns
    (otherwise a dbt build for a day before the first quote exists would fail).
    """
    conformed = conform(data, system, table)
    target_dir = partition_dir(root, system, table, load_date)

    n = conformed.num_rows
    with_meta = conformed.append_column(
        "_loaded_at", pa.array([loaded_at(load_date)] * n, type=pa.timestamp("us", tz="UTC"))
    ).append_column("_batch_id", pa.array([batch_id(load_date, seed)] * n, type=pa.string()))
    with_meta = with_meta.cast(bronze_schema(system, table))

    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / PARTITION_FILE
    tmp = target.with_suffix(".parquet.tmp")
    # Write then rename, so a crash mid-write never leaves a half-written file
    # that a reader could pick up.
    pq.write_table(with_meta, tmp)
    tmp.replace(target)
    # Only once the new file is in place, drop any other file so a rerun replaces the
    # partition rather than adding to it. A crash before this point keeps the old data.
    for old in target_dir.glob("*.parquet"):
        if old != target:
            old.unlink()
    logger.debug("Wrote %d rows to %s", n, target)
    return target
