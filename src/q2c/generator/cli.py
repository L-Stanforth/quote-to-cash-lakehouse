"""Command-line entry point for the synthetic data generator.

Thin wrapper over :func:`q2c.generator.generate`.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date
from pathlib import Path

from q2c.generator.runner import generate

logger = logging.getLogger(__name__)

_REPO_ROOT = Path(__file__).resolve().parents[3]


def default_output() -> Path:
    """Bronze root when ``--output`` isn't given: env ``Q2C_BRONZE_PATH``, else data/bronze.

    A relative value is resolved from the repo root, the same as dbt and ``q2c-backfill``
    do, so the generator writes where the rest of the pipeline reads, from any folder.
    """
    path = Path(os.environ.get("Q2C_BRONZE_PATH", "data/bronze")).expanduser()
    return path if path.is_absolute() else _REPO_ROOT / path


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser for ``q2c-generate``."""
    parser = argparse.ArgumentParser(
        prog="q2c-generate",
        description="Generate synthetic CRM and CPQ data as bronze Parquet.",
    )
    parser.add_argument(
        "--start", type=date.fromisoformat, required=True, help="First day (YYYY-MM-DD)."
    )
    parser.add_argument("--days", type=int, default=1, help="Number of daily batches.")
    parser.add_argument("--seed", type=int, default=42, help="Base random seed.")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Bronze root folder (default: $Q2C_BRONZE_PATH, else data/bronze in the repo).",
    )
    parser.add_argument("--dirty", action="store_true", help="Inject known data-quality issues.")
    parser.add_argument(
        "--write-from",
        type=date.fromisoformat,
        default=None,
        help="Only write partitions from this date (default: --start). Replays from --start.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the generator. Returns a process exit code."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    if args.days < 1:
        logger.error("--days must be at least 1")
        return 2
    try:
        summary = generate(
            start=args.start,
            days=args.days,
            seed=args.seed,
            output=args.output or default_output(),
            dirty=args.dirty,
            write_from=args.write_from,
        )
    except ValueError as exc:
        logger.error("%s", exc)
        return 2
    for name, rows in summary.rows_written.items():
        logger.info("%-22s %8d rows", name, rows)
    logger.info(
        "Done: %d rows in %d partitions (%s to %s, seed=%d, dirty=%s)",
        summary.total_rows,
        summary.partitions_written,
        summary.write_from,
        summary.end,
        summary.seed,
        summary.dirty,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
