"""Lint-only stand-ins for the dbt_utils macros the models use.

sqlfluff's jinja templater can't load dbt packages, so without these any model calling
``dbt_utils.*`` fails to parse. Each stub returns SQL with the same shape as the real
macro's output, which is all the linter needs. dbt itself never imports this file.
"""

from __future__ import annotations


def generate_surrogate_key(field_list: list[str]) -> str:
    """Mimic dbt_utils.generate_surrogate_key: an MD5 over the concatenated fields."""
    parts = ", '-', ".join(f"COALESCE(CAST({field} AS VARCHAR), '')" for field in field_list)
    return f"MD5(CONCAT({parts}))"


def date_spine(datepart: str, start_date: str, end_date: str) -> str:
    """Mimic dbt_utils.date_spine: a one-column query of dates."""
    return (
        "SELECT CAST(RANGE AS DATE) AS date_day "
        f"FROM RANGE(CAST({start_date} AS DATE), CAST({end_date} AS DATE), INTERVAL 1 DAY)"
    )


def star(from_: object = None, **kwargs: object) -> str:
    """Mimic dbt_utils.star with a single placeholder column."""
    return "placeholder_column"
