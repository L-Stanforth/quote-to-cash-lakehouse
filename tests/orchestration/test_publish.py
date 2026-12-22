"""Write-audit-publish: readers only ever see a build that passed."""

import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from q2c.orchestration.publish import WAREHOUSE_ENV, build_path, publish_on_success


@pytest.fixture
def live(tmp_path, monkeypatch) -> Path:
    """A published warehouse holding one row, plus a view over it (as staging has)."""
    path = tmp_path / "w.duckdb"
    monkeypatch.setenv(WAREHOUSE_ENV, str(path))
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE TABLE history AS SELECT 1 AS day")
        con.execute("CREATE VIEW latest AS SELECT MAX(day) AS day FROM history")
    return path


def add_day(day: int) -> None:
    """Stand in for dbt, which finds the warehouse through the environment."""
    with duckdb.connect(os.environ[WAREHOUSE_ENV]) as con:
        con.execute("CREATE TABLE IF NOT EXISTS history (day INTEGER)")
        con.execute("INSERT INTO history VALUES (?)", [day])


def days(path: Path) -> list[int]:
    with duckdb.connect(str(path), read_only=True) as con:
        return [row[0] for row in con.sql("SELECT day FROM history ORDER BY day").fetchall()]


def test_a_passing_build_is_published_only_at_the_end(live) -> None:
    with publish_on_success(live):
        add_day(2)
        assert days(live) == [1]
    assert days(live) == [1, 2]
    with duckdb.connect(str(live), read_only=True) as con:
        assert con.sql("SELECT day FROM latest").fetchall() == [(2,)]


def test_a_failed_build_leaves_live_alone_and_the_next_one_starts_from_live(live) -> None:
    with pytest.raises(ValueError), publish_on_success(live):
        add_day(99)
        raise ValueError("a dbt test failed")
    assert days(live) == [1]
    assert days(build_path(live)) == [1, 99]  # kept for debugging
    assert os.environ[WAREHOUSE_ENV] == str(live)

    with publish_on_success(live):
        add_day(2)
    assert days(live) == [1, 2]


def test_fresh_starts_empty_but_keeps_live_until_it_passes(live) -> None:
    with publish_on_success(live, fresh=True):
        add_day(5)
        assert days(live) == [1]
    assert days(live) == [5]


def test_the_first_ever_build_needs_no_live_warehouse(tmp_path) -> None:
    live = tmp_path / "new.duckdb"
    with publish_on_success(live):
        add_day(1)
    assert days(live) == [1]


def test_unsaved_writes_are_never_published(live) -> None:
    with pytest.raises(RuntimeError), publish_on_success(live) as build:
        still_open = duckdb.connect(str(build))
        still_open.execute("INSERT INTO history VALUES (2)")
    still_open.close()
    assert days(live) == [1]


def in_another_process(code: str, path: Path) -> subprocess.CompletedProcess:
    script = f"import sys; from pathlib import Path; import duckdb\n{code}"
    return subprocess.run([sys.executable, "-c", script, str(path)], capture_output=True, text=True)


def test_a_second_build_at_the_same_time_is_refused(live) -> None:
    second = (
        "from q2c.orchestration.publish import publish_on_success\n"
        "with publish_on_success(Path(sys.argv[1])): pass"
    )
    with publish_on_success(live):
        add_day(2)
        result = in_another_process(second, live)
        assert result.returncode != 0
        assert "lock" in result.stderr
    assert days(live) == [1, 2]


@pytest.mark.parametrize("fresh", [False, True])
def test_direct_writes_during_a_build_are_refused_but_reads_are_not(live, fresh) -> None:
    """Otherwise publishing would silently overwrite whatever they wrote."""
    with publish_on_success(live, fresh=fresh):
        add_day(2)
        write = in_another_process("duckdb.connect(sys.argv[1])", live)
        read = in_another_process("duckdb.connect(sys.argv[1], read_only=True)", live)
    assert write.returncode != 0
    assert "lock" in write.stderr
    assert read.returncode == 0, read.stderr


def test_writes_left_behind_by_a_crash_are_kept(live) -> None:
    crash = (
        "import os; con = duckdb.connect(sys.argv[1])\n"
        "con.execute('INSERT INTO history VALUES (2)'); os._exit(1)"
    )
    in_another_process(crash, live)
    assert live.with_name("w.duckdb.wal").exists()
    with publish_on_success(live):
        add_day(3)
    assert days(live) == [1, 2, 3]
    assert not live.with_name("w.duckdb.wal").exists()
