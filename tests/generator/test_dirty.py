"""--dirty mode: every injected issue type shows up, and the clean data underneath is unchanged."""

from __future__ import annotations

from datetime import date
from typing import Any

Rows = list[dict[str, Any]]
Tables = dict[str, Rows]

CLEAN_STATUSES = {"Draft", "Submitted", "Approved", "Accepted", "Rejected", "Expired", "Superseded"}
CLEAN_STEPS = {"1-Qualify", "2-Develop", "3-Propose", "4-Close"}


def _exact_duplicates(rows: Rows) -> int:
    seen = [tuple(sorted(r.items())) for r in rows]
    return len(seen) - len(set(seen))


def test_duplicate_rows(dirty_tables: Tables, clean_tables: Tables) -> None:
    for name in ("crm.opportunity", "cpq.quote", "cpq.quote_line"):
        assert _exact_duplicates(dirty_tables[name]) > 0, name
        assert _exact_duplicates(clean_tables[name]) == 0, name


def test_null_foreign_keys(dirty_tables: Tables, clean_tables: Tables) -> None:
    for name, column in [
        ("cpq.quote_line", "productId"),
        ("crm.contact", "parentcustomerid"),
        ("crm.opportunity", "customerid"),
    ]:
        assert any(r[column] is None for r in dirty_tables[name]), (name, column)
        assert all(r[column] is not None for r in clean_tables[name]), (name, column)


def test_late_arriving_rows_keep_their_original_timestamp(dirty_tables: Tables) -> None:
    late = [
        r for r in dirty_tables["cpq.quote"]
        if 1 <= (r["load_date"] - date.fromisoformat(r["updatedAt"][:10])).days <= 3
    ]  # fmt: skip
    assert late
    late_crm = [
        r for r in dirty_tables["crm.opportunity"]
        if 1 <= (r["load_date"] - r["modifiedon"].date()).days <= 3
    ]  # fmt: skip
    assert late_crm


def test_inconsistent_casing(dirty_tables: Tables) -> None:
    assert any(r["status"] not in CLEAN_STATUSES for r in dirty_tables["cpq.quote"])
    assert any(r["stepname"] not in CLEAN_STEPS for r in dirty_tables["crm.opportunity"])
    assert any(
        r["emailaddress1"] != r["emailaddress1"].lower() for r in dirty_tables["crm.contact"]
    )
    # values that are only miscased still match once normalised
    assert all(r["status"].title() in CLEAN_STATUSES for r in dirty_tables["cpq.quote"])


def test_clean_data_underneath_is_unchanged(dirty_tables: Tables, clean_tables: Tables) -> None:
    for name, key in [
        ("crm.opportunity", "opportunityid"),
        ("cpq.quote", "quoteId"),
        ("crm.account", "accountid"),
    ]:
        clean_ids = {r[key] for r in clean_tables[name]}
        dirty_ids = {r[key] for r in dirty_tables[name]}
        assert dirty_ids <= clean_ids
        assert len(dirty_ids) > 0.9 * len(clean_ids)
