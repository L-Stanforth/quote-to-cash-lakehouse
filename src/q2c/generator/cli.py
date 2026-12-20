"""Command-line entry point for the synthetic data generator.

Milestone 1 stub: parses and validates arguments only. The generation logic
arrives in milestone 2.
"""

from __future__ import annotations

import argparse
import logging
from datetime import date
from pathlib import Path

logger = logging.getLogger(__name__)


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
        "--output", type=Path, default=Path("data/bronze"), help="Bronze root folder."
    )
    parser.add_argument("--dirty", action="store_true", help="Inject known data-quality issues.")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the generator. Returns a process exit code."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    if args.days < 1:
        logger.error("--days must be at least 1")
        return 2
    logger.info(
        "Generator not implemented yet (start=%s, days=%d, seed=%d, dirty=%s)",
        args.start,
        args.days,
        args.seed,
        args.dirty,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
