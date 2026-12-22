"""Write-audit-publish for the DuckDB warehouse file (ADR 0013).

Every pipeline build writes to a private copy of the warehouse. Only when the build and
all its tests pass does the copy replace the live file, so readers never see a failed or
half-finished build.
"""

from __future__ import annotations

import logging
import os
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb

logger = logging.getLogger(__name__)

WAREHOUSE_ENV = "Q2C_WAREHOUSE_PATH"


def build_path(live: Path) -> Path:
    """Where the working copy of ``live`` is built.

    It keeps the live file's name because DuckDB names the catalog after the file, and it
    sits under the same folder so the final rename stays on one filesystem (and is atomic).
    """
    return live.parent / "build" / live.name


def _wal(database: Path) -> Path:
    return database.with_name(database.name + ".wal")


@contextmanager
def _hold_still(live: Path, copy_to: Path | None) -> Iterator[None]:
    """Copy ``live`` if asked, and stop anything else writing to it until the block ends.

    Without this, whatever a direct dbt run or a DuckDB session wrote to the live file during
    the build would be overwritten when the build is published. Readers aren't affected.
    """
    if not live.exists():
        yield
        return
    if _wal(live).exists():
        # A direct writer crashed: opening the file folds its saved writes back in. If the
        # writer is still running, DuckDB refuses to open it.
        duckdb.connect(str(live)).close()
    before = live.stat()
    if copy_to is not None:
        shutil.copy2(live, copy_to)
    # A read-only connection is a shared lock: other readers may join, writers may not. It
    # has to come after the copy, because closing any handle on a file drops its POSIX locks.
    with duckdb.connect(str(live), read_only=True):
        after = live.stat()
        if (after.st_mtime_ns, after.st_size) != (before.st_mtime_ns, before.st_size):
            raise RuntimeError(f"{live} changed while it was being copied. Try again.")
        yield


@contextmanager
def publish_on_success(live: Path, *, fresh: bool = False) -> Iterator[Path]:
    """Point dbt at a copy of ``live``, and swap it in only if the block succeeds.

    The copy carries the snapshot history, so a failed build adds nothing to the live
    history either and the same days can simply be run again. With ``fresh=True`` the copy
    starts empty. After a failure the rejected build is kept for debugging, and the next
    build replaces it. The caller must run the tests inside the block.
    """
    build = build_path(live)
    build.parent.mkdir(parents=True, exist_ok=True)

    # Two builds at once would each publish and the second would lose the first's history.
    # Holding this small database open makes DuckDB refuse a second builder, and the
    # operating system releases the lock if the process dies.
    with duckdb.connect(str(build.with_name(f"{live.stem}.lock.duckdb"))):
        for leftover in (build, _wal(build)):
            leftover.unlink(missing_ok=True)
        with _hold_still(live, copy_to=None if fresh else build):
            previous = os.environ.get(WAREHOUSE_ENV)
            os.environ[WAREHOUSE_ENV] = str(build)
            try:
                yield build
            except BaseException:
                logger.error("Build failed: %s is unchanged. Rejected build: %s", live, build)
                raise
            finally:
                if previous is None:
                    del os.environ[WAREHOUSE_ENV]
                else:
                    os.environ[WAREHOUSE_ENV] = previous

            if _wal(build).exists():
                raise RuntimeError(f"{build} still has unsaved writes, so it can't be published")
            os.replace(build, live)
            logger.info("Published %s", live)
