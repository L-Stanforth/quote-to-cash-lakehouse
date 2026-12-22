"""Export the gold tables to demo/warehouse.duckdb, the file the hosted dashboard reads.

Only the marts go in: the dashboard reads nothing else, and the staging views would
carry the local path of the bronze folder. Run it after a full build:

    uv run python tools/export_demo.py
"""

from pathlib import Path

import duckdb

from q2c.dashboard.metrics import warehouse_path

DEMO = Path(__file__).resolve().parents[1] / "demo" / "warehouse.duckdb"


def main() -> None:
    """Replace the demo file with the current gold tables."""
    source = warehouse_path()
    if not source.exists():
        raise SystemExit(f"No warehouse at {source}. Run q2c-backfill first.")
    DEMO.parent.mkdir(exist_ok=True)
    DEMO.unlink(missing_ok=True)
    with duckdb.connect(str(DEMO)) as con:
        con.execute(f"ATTACH '{source}' AS source (READ_ONLY)")
        con.execute("CREATE SCHEMA marts")
        tables = con.sql(
            "SELECT table_name FROM duckdb_tables() "
            "WHERE database_name = 'source' AND schema_name = 'marts' ORDER BY table_name"
        ).fetchall()
        for (table,) in tables:
            con.execute(f"CREATE TABLE marts.{table} AS FROM source.marts.{table}")
    print(f"Wrote {len(tables)} tables to {DEMO} ({DEMO.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
