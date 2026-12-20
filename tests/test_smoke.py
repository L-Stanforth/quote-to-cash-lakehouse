"""Smoke tests: the package imports and the CLI parses arguments."""

from datetime import date

import q2c
from q2c.generator.cli import build_parser, main


def test_package_has_version() -> None:
    assert q2c.__version__


def test_cli_parses_arguments() -> None:
    args = build_parser().parse_args(["--start", "2025-01-01", "--days", "30", "--seed", "7"])
    assert args.start == date(2025, 1, 1)
    assert args.days == 30
    assert args.seed == 7
    assert args.dirty is False


def test_cli_rejects_zero_days() -> None:
    assert main(["--start", "2025-01-01", "--days", "0"]) == 2
