"""The command-line entry point, end to end."""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq

from q2c.generator.cli import main


def test_cli_writes_bronze_partitions(tmp_path: Path) -> None:
    code = main(["--start", "2025-01-01", "--days", "5", "--seed", "3", "--output", str(tmp_path)])
    assert code == 0
    first_day = tmp_path / "crm" / "account" / "load_date=2025-01-01" / "part-0.parquet"
    table = pq.read_table(first_day)
    assert table.num_rows >= 300
    assert {"_loaded_at", "_batch_id"} <= set(table.column_names)


def test_cli_dirty_and_write_from(tmp_path: Path) -> None:
    code = main(
        [
            "--start", "2025-01-01",
            "--days", "10",
            "--output", str(tmp_path),
            "--dirty",
            "--write-from", "2025-01-08",
        ]
    )  # fmt: skip
    assert code == 0
    assert not (tmp_path / "crm" / "account" / "load_date=2025-01-01").exists()
    assert (tmp_path / "crm" / "opportunity" / "load_date=2025-01-08").exists()


def test_cli_rejects_bad_write_from(tmp_path: Path) -> None:
    args = ["--start", "2025-01-01", "--days", "3", "--output", str(tmp_path)]
    assert main([*args, "--write-from", "2026-01-01"]) == 2
    assert main(["--start", "2025-01-01", "--days", "0", "--output", str(tmp_path)]) == 2
