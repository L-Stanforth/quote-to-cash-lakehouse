"""Replay the warehouse one day at a time so the SCD2 snapshots capture real history.

dbt snapshots only see the state of the data when they run (ADR 0002). So for each day
D in order, I rebuild just the snapshots and the models upstream of them with
``as_of_date = D``, then finish with one full ``dbt build`` (models and tests) as at
the last day. Dagster uses the same :func:`replay_snapshots`.

I parse the dbt project once and reuse the manifest for every day. dbt otherwise
reparses the whole project whenever ``--vars`` changes, which roughly doubles the cost of
each day. Vars are still applied, because model SQL is compiled at run time.

It all happens in a copy of the warehouse, which replaces the live file only if every
step succeeds (see :mod:`q2c.orchestration.publish`).
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from q2c.orchestration.publish import publish_on_success

if TYPE_CHECKING:
    from dbt.cli.main import dbtRunner

logger = logging.getLogger(__name__)

# The snapshots and everything upstream of them (staging views, *_current views).
# These names are a contract with transform/snapshots/.
SNAPSHOT_SELECTION: tuple[str, ...] = ("+snp_cpq__product", "+snp_cpq__price_list_item")

_REPO_ROOT = Path(__file__).resolve().parents[3]

# Same defaults as transform/profiles.yml and the dbt sources. Relative values are
# resolved against the repo root (see pin_data_paths).
PATH_DEFAULTS: dict[str, str] = {
    "Q2C_WAREHOUSE_PATH": "data/warehouse.duckdb",
    "Q2C_BRONZE_PATH": "data/bronze",
}


def pin_data_paths(root: Path = _REPO_ROOT) -> dict[str, Path]:
    """Make the warehouse and bronze paths absolute and export them for dbt.

    dbt resolves the relative defaults in its profile and sources against the current
    directory. Pinning them to the repo root means the same file is built and replaced
    wherever the command is run from.
    """
    pinned: dict[str, Path] = {}
    for name, default in PATH_DEFAULTS.items():
        path = Path(os.environ.get(name, default)).expanduser()
        if not path.is_absolute():
            path = root / path
        os.environ[name] = str(path)
        pinned[name] = path
    return pinned


class DbtCommandError(RuntimeError):
    """Raised when a dbt command doesn't succeed."""


@dataclass(frozen=True)
class DbtSettings:
    """Where the dbt project lives and where it writes.

    ``target_path`` is optional. Setting it keeps this process's compiled files apart
    from any other dbt run in the same project (handy while developing).
    """

    project_dir: Path = _REPO_ROOT / "transform"
    profiles_dir: Path = _REPO_ROOT / "transform"
    target_path: Path | None = None

    def base_args(self) -> list[str]:
        """Flags every dbt command needs."""
        args = ["--project-dir", str(self.project_dir), "--profiles-dir", str(self.profiles_dir)]
        if self.target_path is not None:
            args += ["--target-path", str(self.target_path)]
        return args


Invoke = Callable[[list[str]], None]


@dataclass
class DbtInvoker:
    """Runs dbt in-process, parsing the project once and reusing the manifest."""

    settings: DbtSettings = field(default_factory=DbtSettings)
    _runner: dbtRunner | None = field(default=None, init=False, repr=False)

    def _ensure_ready(self) -> None:
        # Imported here so the rest of the package doesn't pay dbt's import cost.
        from dbt.cli.main import dbtRunner

        if self._runner is not None:
            return
        if not (self.settings.project_dir / "dbt_packages" / "dbt_utils").exists():
            self._check(dbtRunner().invoke(["deps", *self.settings.base_args()]), ["deps"])
        parsed = dbtRunner().invoke(["parse", "--quiet", *self.settings.base_args()])
        self._check(parsed, ["parse"])
        self._runner = dbtRunner(manifest=parsed.result)

    @staticmethod
    def _check(result: object, args: Sequence[str]) -> None:
        if not getattr(result, "success", False):
            raise DbtCommandError(f"dbt {' '.join(args)} failed") from getattr(
                result, "exception", None
            )

    def __call__(self, args: list[str]) -> None:
        """Run one dbt command, e.g. ``["build", "--select", "x"]``."""
        from dbt.adapters.duckdb.connections import DuckDBConnectionManager

        self._ensure_ready()
        if self._runner is None:  # pragma: no cover - _ensure_ready always sets it
            raise DbtCommandError("dbt runner was not initialised")
        try:
            result = self._runner.invoke([*args, *self.settings.base_args()])
        finally:
            # In-process, dbt-duckdb keeps the file open after a command. Close it so every
            # write is in the file before it's published.
            DuckDBConnectionManager.close_all_connections()
        self._check(result, args)


def daterange(start: date, end: date) -> Iterator[date]:
    """Every date from ``start`` to ``end`` inclusive."""
    if end < start:
        raise ValueError(f"end {end} is before start {start}")
    for offset in range((end - start).days + 1):
        yield start + timedelta(days=offset)


def as_of_vars(day: date) -> str:
    """The ``--vars`` value that pins a build to one day."""
    return f"{{as_of_date: '{day.isoformat()}'}}"


def snapshot_day(invoke: Invoke, day: date) -> None:
    """Rebuild the snapshot inputs as at ``day`` and take that day's snapshot."""
    invoke(
        [
            "build",
            "--quiet",
            "--select",
            *SNAPSHOT_SELECTION,
            "--exclude",
            "resource_type:test",
            "--vars",
            as_of_vars(day),
        ]
    )


def replay_snapshots(invoke: Invoke, days: Sequence[date]) -> None:
    """Take the snapshot for each day in order."""
    for index, day in enumerate(days, start=1):
        snapshot_day(invoke, day)
        if index == 1 or index % 30 == 0 or index == len(days):
            logger.info("Snapshotted %s (%d/%d)", day, index, len(days))


def final_build(invoke: Invoke, as_of: date) -> None:
    """Build and test everything as at ``as_of``."""
    invoke(["build", "--vars", as_of_vars(as_of)])


@dataclass(frozen=True)
class BackfillSummary:
    """What a backfill did."""

    start: date
    end: date
    days: int
    seconds: float


def backfill(
    start: date,
    end: date,
    invoke: Invoke | None = None,
    *,
    fresh: bool = False,
    warehouse: Path | None = None,
) -> BackfillSummary:
    """Replay snapshots for every day from ``start`` to ``end``, then build everything.

    The result is published only if every step succeeds. With ``fresh=True`` the build
    starts from an empty warehouse, so the snapshots start empty. Without it, replaying days
    that were already captured is harmless: a snapshot only records a version whose
    ``modified_at`` is newer than the one it has.
    """
    days = list(daterange(start, end))
    invoke = invoke or DbtInvoker()
    if warehouse is None:
        warehouse = pin_data_paths()["Q2C_WAREHOUSE_PATH"]

    began = time.perf_counter()
    with publish_on_success(warehouse, fresh=fresh):
        replay_snapshots(invoke, days)
        logger.info("Final build as at %s", end)
        final_build(invoke, end)

    summary = BackfillSummary(start, end, len(days), round(time.perf_counter() - began, 1))
    logger.info("Backfill done: %d days in %.1fs", summary.days, summary.seconds)
    return summary


def build_parser() -> argparse.ArgumentParser:
    """Argument parser for ``q2c-backfill``."""
    parser = argparse.ArgumentParser(
        prog="q2c-backfill",
        description="Replay dbt snapshots day by day, then build and test the warehouse.",
    )
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="First day.")
    parser.add_argument("--end", type=date.fromisoformat, required=True, help="Last day.")
    parser.add_argument(
        "--fresh",
        action="store_true",
        help="Start from an empty warehouse, replacing the current one if the build passes.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``q2c-backfill``. Returns a process exit code."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    try:
        backfill(args.start, args.end, fresh=args.fresh)
    except (DbtCommandError, ValueError) as exc:
        logger.error("%s", exc)
        return 1
    except Exception:  # anything unexpected: log it with the traceback, exit cleanly
        logger.exception("Backfill failed unexpectedly")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
