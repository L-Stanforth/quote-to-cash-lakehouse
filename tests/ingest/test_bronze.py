"""Tests for the bronze writer and schema contract."""

from datetime import UTC, date, datetime

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest

from q2c.ingest.bronze import (
    BronzeContractError,
    batch_id,
    conform,
    partition_dir,
    write_partition,
)
from q2c.ingest.schemas import SOURCE_SCHEMAS, bronze_schema

LOAD_DATE = date(2025, 1, 6)


def _products(n: int = 2) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "updatedAt": ["2025-01-06T09:00:00Z"] * n,
            "productId": [f"p{i}" for i in range(n)],
            "sku": [f"SKU-{i}" for i in range(n)],
            "productName": [f"Widget {i}" for i in range(n)],
            "productFamily": ["Hardware"] * n,
            "unitOfMeasure": ["Each"] * n,
            "isActive": [True] * n,
            "createdAt": ["2025-01-06T09:00:00Z"] * n,
        }
    )


def test_every_table_has_metadata_columns() -> None:
    for system, table in SOURCE_SCHEMAS:
        names = bronze_schema(system, table).names
        assert names[-2:] == ["_loaded_at", "_batch_id"]


def test_batch_id_is_deterministic() -> None:
    assert batch_id(LOAD_DATE, 42) == batch_id(LOAD_DATE, 42)
    assert batch_id(LOAD_DATE, 42) != batch_id(LOAD_DATE, 43)
    assert batch_id(LOAD_DATE, 42) != batch_id(date(2025, 1, 7), 42)


def test_conform_reorders_columns_to_contract() -> None:
    table = conform(_products(), "cpq", "product")
    assert table.schema == SOURCE_SCHEMAS[("cpq", "product")]


def test_conform_rejects_missing_column() -> None:
    with pytest.raises(BronzeContractError, match="missing=\\['sku'\\]"):
        conform(_products().drop("sku"), "cpq", "product")


def test_conform_rejects_unexpected_column() -> None:
    with pytest.raises(BronzeContractError, match="unexpected=\\['colour'\\]"):
        conform(_products().with_columns(colour=pl.lit("red")), "cpq", "product")


def test_conform_rejects_unknown_table() -> None:
    with pytest.raises(BronzeContractError, match="Unknown"):
        conform(_products(), "cpq", "nope")


def test_write_partition_layout_and_metadata(tmp_path) -> None:
    path = write_partition(_products(), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    assert path == partition_dir(tmp_path, "cpq", "product", LOAD_DATE) / "part-0.parquet"
    assert path.parent.name == "load_date=2025-01-06"

    written = pq.read_table(path)
    assert written.schema == bronze_schema("cpq", "product")
    assert set(written.column("_batch_id").to_pylist()) == {batch_id(LOAD_DATE, 42)}
    assert set(written.column("_loaded_at").to_pylist()) == {
        datetime(2025, 1, 6, 23, 0, tzinfo=UTC)
    }


def test_rewriting_a_partition_replaces_it(tmp_path) -> None:
    """Idempotency: running the same day twice must not duplicate rows."""
    write_partition(_products(3), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    path = write_partition(_products(2), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    assert pq.read_table(path).num_rows == 2
    assert len(list(path.parent.glob("*.parquet"))) == 1


def test_failed_rewrite_keeps_the_previous_partition(tmp_path, monkeypatch) -> None:
    """A crash mid-write must not leave the day missing, or dbt would build with a hole."""
    path = write_partition(_products(3), tmp_path, "cpq", "product", LOAD_DATE, seed=42)

    def crash(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr("q2c.ingest.bronze.pq.write_table", crash)
    with pytest.raises(OSError, match="disk full"):
        write_partition(_products(2), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    assert pq.read_table(path).num_rows == 3


def test_rewrite_removes_other_files_in_the_partition(tmp_path) -> None:
    path = write_partition(_products(3), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    stray = path.with_name("part-1.parquet")
    stray.write_bytes(path.read_bytes())
    write_partition(_products(2), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    assert list(path.parent.glob("*.parquet")) == [path]


def test_empty_batch_replaces_partition_with_schema_only_file(tmp_path) -> None:
    """An empty day writes a zero-row file, so readers always find the full schema."""
    write_partition(_products(), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    path = write_partition(_products(0), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    written = pq.read_table(path)
    assert written.num_rows == 0
    assert written.schema == bronze_schema("cpq", "product")
    assert list(path.parent.glob("*.parquet")) == [path]


def test_duckdb_reads_table_with_only_empty_partitions(tmp_path) -> None:
    """A table with no rows yet must still be queryable, with its columns."""
    write_partition(_products(0), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    glob = (tmp_path / "cpq" / "product" / "*" / "*.parquet").as_posix()
    relation = duckdb.sql(f"SELECT * FROM read_parquet('{glob}', hive_partitioning = TRUE)")
    assert "productId" in relation.columns
    assert "load_date" in relation.columns
    assert relation.fetchall() == []


def test_duckdb_reads_load_date_from_partition_path(tmp_path) -> None:
    """This is how dbt will read bronze, so check the Hive partitioning works."""
    write_partition(_products(), tmp_path, "cpq", "product", LOAD_DATE, seed=42)
    write_partition(_products(1), tmp_path, "cpq", "product", date(2025, 1, 7), seed=42)
    glob = (tmp_path / "cpq" / "product" / "*" / "*.parquet").as_posix()
    rows = duckdb.sql(
        f"""
        SELECT
            CAST(load_date AS DATE) AS load_date,
            COUNT(*) AS row_count
        FROM read_parquet('{glob}', hive_partitioning = TRUE)
        GROUP BY ALL
        ORDER BY load_date
        """
    ).fetchall()
    assert rows == [(date(2025, 1, 6), 2), (date(2025, 1, 7), 1)]
