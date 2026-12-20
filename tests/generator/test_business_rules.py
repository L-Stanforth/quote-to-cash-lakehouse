"""Clean-mode business rules, referential integrity and the SCD2 change events."""

from __future__ import annotations

import uuid
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pytest

Rows = list[dict[str, Any]]
Tables = dict[str, Rows]

QUOTE_STATUSES = {"Draft", "Submitted", "Approved", "Accepted", "Rejected", "Expired", "Superseded"}
STEPS = ["1-Qualify", "2-Develop", "3-Propose", "4-Close"]


def latest(rows: Rows, key: str) -> dict[str, dict[str, Any]]:
    """Current state per key. Rows are ordered by load date, so the last one wins."""
    return {row[key]: row for row in rows}


def history(rows: Rows, key: str) -> dict[str, Rows]:
    out: dict[str, Rows] = defaultdict(list)
    for row in rows:
        out[row[key]].append(row)
    return out


def day_of(stamp: str | datetime) -> date:
    return stamp.date() if isinstance(stamp, datetime) else date.fromisoformat(stamp[:10])


@pytest.fixture(scope="module")
def opps(clean_tables: Tables) -> dict[str, dict[str, Any]]:
    return latest(clean_tables["crm.opportunity"], "opportunityid")


@pytest.fixture(scope="module")
def quotes(clean_tables: Tables) -> dict[str, dict[str, Any]]:
    return latest(clean_tables["cpq.quote"], "quoteId")


# --------------------------------------------------------------------------- volumes
def test_reference_data_volumes(clean_tables: Tables) -> None:
    day_one = date(2025, 1, 1)
    users = [r for r in clean_tables["crm.systemuser"] if r["load_date"] == day_one]
    assert 20 <= len(users) <= 30
    assert 3 <= sum(u["title"] == "Sales Manager" for u in users) <= 6
    products = {r["productId"] for r in clean_tables["cpq.product"]}
    assert 55 <= len(products) <= 70
    price_lists = clean_tables["cpq.price_list"]
    assert sorted(r["currency"] for r in price_lists) == ["EUR", "GBP", "USD"]
    accounts = [r for r in clean_tables["crm.account"] if r["load_date"] == day_one]
    assert len(accounts) == 300
    per_account = Counter(c["parentcustomerid"] for c in clean_tables["crm.contact"])
    assert all(1 <= n <= 3 for n in per_account.values())
    assert len(latest(clean_tables["crm.account"], "accountid")) > 300  # grows


def test_ids_are_uuid4_and_money_is_decimal(clean_tables: Tables) -> None:
    for row in clean_tables["crm.opportunity"][:50]:
        assert uuid.UUID(row["opportunityid"]).version == 4
        assert isinstance(row["estimatedvalue"], Decimal)


def test_weekends_have_no_sales_activity(clean_tables: Tables) -> None:
    for name in ("crm.opportunity", "cpq.quote", "cpq.quote_line", "cpq.quote_approval"):
        assert all(row["load_date"].weekday() < 5 for row in clean_tables[name]), name


# --------------------------------------------------------------------------- opportunities
def test_opportunity_lifecycle(clean_tables: Tables, opps: dict[str, dict[str, Any]]) -> None:
    for opp_id, rows in history(clean_tables["crm.opportunity"], "opportunityid").items():
        steps = [STEPS.index(r["stepname"]) for r in rows]
        assert steps == sorted(steps), f"{opp_id} went backwards"
        assert steps[0] == 0
        assert [r["statecode"] for r in rows][:-1] == [0] * (len(rows) - 1)

    for opp in opps.values():
        if opp["statecode"] == 0:
            assert opp["stepname"] != "4-Close"
            assert opp["actualclosedate"] is None
            assert opp["actualvalue"] is None
        else:
            assert opp["stepname"] == "4-Close"
            assert opp["actualclosedate"] is not None
            assert opp["actualclosedate"] == opp["modifiedon"].date()
        if opp["statecode"] == 1:
            assert opp["actualvalue"] is not None
        if opp["statecode"] == 2:
            assert opp["actualvalue"] is None


def test_win_rate_and_cycle_time_are_realistic(opps: dict[str, dict[str, Any]]) -> None:
    closed = [o for o in opps.values() if o["statecode"] in (1, 2)]
    assert len(closed) > 100
    win_rate = sum(o["statecode"] == 1 for o in closed) / len(closed)
    assert 0.25 <= win_rate <= 0.45, win_rate
    cycles = [(o["actualclosedate"] - o["createdon"].date()).days for o in closed]
    assert min(cycles) >= 20
    assert max(cycles) <= 110


def test_won_opportunities_have_exactly_one_accepted_quote(
    clean_tables: Tables, opps: dict[str, dict[str, Any]], quotes: dict[str, dict[str, Any]]
) -> None:
    accepted: dict[str, set[str]] = defaultdict(set)
    for row in clean_tables["cpq.quote"]:
        if row["status"] == "Accepted":
            accepted[row["opportunityId"]].add(row["quoteId"])
    for opp_id, opp in opps.items():
        if opp["statecode"] == 1:
            assert len(accepted[opp_id]) == 1, opp_id
            (quote_id,) = accepted[opp_id]
            assert quotes[quote_id]["status"] == "Accepted"
            total = sum(
                Decimal(str(line["netPrice"]))
                for line in clean_tables["cpq.quote_line"]
                if line["quoteId"] == quote_id
            )
            assert opp["actualvalue"] == total.quantize(Decimal("0.01"))
        else:
            assert not accepted[opp_id], opp_id


# --------------------------------------------------------------------------- quotes
def test_quote_versions_and_supersession(
    clean_tables: Tables, opps: dict[str, dict[str, Any]], quotes: dict[str, dict[str, Any]]
) -> None:
    by_number: dict[str, Rows] = defaultdict(list)
    for quote in quotes.values():
        by_number[quote["quoteNumber"]].append(quote)
    revised = 0
    for versions in by_number.values():
        versions.sort(key=lambda q: q["version"])
        assert [q["version"] for q in versions] == list(range(1, len(versions) + 1))
        assert len({q["opportunityId"] for q in versions}) == 1
        assert all(q["status"] == "Superseded" for q in versions[:-1])
        assert versions[-1]["status"] != "Superseded"
        revised += len(versions) > 1
    assert revised > 5
    assert {q["status"] for q in quotes.values()} <= QUOTE_STATUSES
    # Quotes only exist once an opportunity has reached Propose.
    assert all(opps[q["opportunityId"]]["stepname"] in STEPS[2:] for q in quotes.values())


def test_quote_lines_are_immutable_and_priced_correctly(
    clean_tables: Tables, quotes: dict[str, dict[str, Any]]
) -> None:
    lines = clean_tables["cpq.quote_line"]
    assert len({line["quoteLineId"] for line in lines}) == len(lines)  # never re-emitted

    # Reconstruct price history per (price list, product) from the change events.
    prices: dict[tuple[str, str], list[tuple[str, float]]] = defaultdict(list)
    for item in clean_tables["cpq.price_list_item"]:
        prices[(item["priceListId"], item["productId"])].append(
            (item["updatedAt"][:10], item["listPrice"])
        )

    first_line_day = {}
    for line in lines:
        quote = quotes[line["quoteId"]]
        first_line_day.setdefault(line["quoteId"], line["load_date"])
        assert line["load_date"] == day_of(quote["quoteDate"])
        assert line["netPrice"] == pytest.approx(
            round(line["quantity"] * line["listPrice"] * (1 - line["discountPercent"] / 100), 2)
        )
        valid = [
            p
            for d, p in prices[(quote["priceListId"], line["productId"])]
            if d <= quote["quoteDate"]
        ]
        assert line["listPrice"] == valid[-1]
        assert 0 <= line["discountPercent"] <= 100
    # every quote version has at least one line, all written the same day
    assert set(first_line_day) == set(quotes)


# --------------------------------------------------------------------------- approvals
def test_discounts_over_20_percent_need_a_manager_approval(
    clean_tables: Tables, quotes: dict[str, dict[str, Any]]
) -> None:
    max_discount: dict[str, float] = defaultdict(float)
    for line in clean_tables["cpq.quote_line"]:
        max_discount[line["quoteId"]] = max(max_discount[line["quoteId"]], line["discountPercent"])
    approvals = history(clean_tables["cpq.quote_approval"], "quoteId")
    managers = {
        u["systemuserid"] for u in latest(clean_tables["crm.systemuser"], "systemuserid").values()
        if u["title"] == "Sales Manager"
    }  # fmt: skip

    needs = {q for q, d in max_discount.items() if d > 20}
    # Approval rows only exist for quotes that need one...
    assert set(approvals) <= needs
    # ...and any such quote that got past Draft and wasn't dropped by the customer has one.
    progressed = {
        q
        for q, row in quotes.items()
        if row["status"] in ("Submitted", "Approved", "Accepted", "Superseded")
    }
    assert needs & progressed <= set(approvals)
    assert any(max_discount[q] == 20 for q in max_discount)  # the boundary is exercised

    ever_approved = {
        row["quoteId"]
        for row in clean_tables["cpq.quote"]
        if row["status"] in ("Approved", "Accepted")
    }
    for quote_id, rows in approvals.items():
        assert [r["decision"] for r in rows][0] == "Pending"
        assert rows[-1]["decision"] in ("Pending", "Approved", "Rejected")
        assert rows[0]["decidedAt"] is None
        assert rows[-1]["approverId"] in managers
        assert rows[-1]["approverId"] != quotes[quote_id]["ownerId"]
        assert rows[-1]["maxDiscountPercent"] == max_discount[quote_id]
        if rows[-1]["decision"] != "Pending":
            assert rows[-1]["decidedAt"] is not None
            assert rows[-1]["decidedAt"] > rows[-1]["requestedAt"]
    for quote_id in ever_approved & needs:
        assert approvals[quote_id][-1]["decision"] == "Approved"


def test_rejected_approvals_lead_to_lower_discount_revisions(
    clean_tables: Tables, quotes: dict[str, dict[str, Any]]
) -> None:
    max_discount: dict[str, float] = defaultdict(float)
    for line in clean_tables["cpq.quote_line"]:
        max_discount[line["quoteId"]] = max(max_discount[line["quoteId"]], line["discountPercent"])
    by_number_version = {(q["quoteNumber"], q["version"]): q for q in quotes.values()}

    rejected = [a for a in latest(clean_tables["cpq.quote_approval"], "approvalId").values()
                if a["decision"] == "Rejected"]  # fmt: skip
    assert rejected
    lower = 0
    for approval in rejected:
        quote = quotes[approval["quoteId"]]
        successor = by_number_version.get((quote["quoteNumber"], quote["version"] + 1))
        if successor:
            lower += max_discount[successor["quoteId"]] < max_discount[quote["quoteId"]]
    assert lower >= 1


# --------------------------------------------------------------------------- integrity
def test_foreign_keys_resolve(clean_tables: Tables) -> None:
    ids = {
        name: {row[col] for row in clean_tables[name]}
        for name, col in [
            ("crm.systemuser", "systemuserid"),
            ("crm.account", "accountid"),
            ("crm.contact", "contactid"),
            ("crm.opportunity", "opportunityid"),
            ("cpq.product", "productId"),
            ("cpq.price_list", "priceListId"),
            ("cpq.quote", "quoteId"),
        ]
    }
    checks = [
        ("crm.account", "ownerid", "crm.systemuser"),
        ("crm.contact", "parentcustomerid", "crm.account"),
        ("crm.opportunity", "customerid", "crm.account"),
        ("crm.opportunity", "parentcontactid", "crm.contact"),
        ("crm.opportunity", "ownerid", "crm.systemuser"),
        ("cpq.price_list_item", "priceListId", "cpq.price_list"),
        ("cpq.price_list_item", "productId", "cpq.product"),
        ("cpq.quote", "opportunityId", "crm.opportunity"),
        ("cpq.quote", "accountId", "crm.account"),
        ("cpq.quote", "ownerId", "crm.systemuser"),
        ("cpq.quote", "priceListId", "cpq.price_list"),
        ("cpq.quote_line", "quoteId", "cpq.quote"),
        ("cpq.quote_line", "productId", "cpq.product"),
        ("cpq.quote_approval", "quoteId", "cpq.quote"),
        ("cpq.quote_approval", "approverId", "crm.systemuser"),
    ]
    for table, column, parent in checks:
        for row in clean_tables[table]:
            assert row[column] in ids[parent], f"{table}.{column}={row[column]}"


def test_quote_matches_opportunity_account_and_owner(
    quotes: dict[str, dict[str, Any]], opps: dict[str, dict[str, Any]]
) -> None:
    for quote in quotes.values():
        opp = opps[quote["opportunityId"]]
        assert quote["accountId"] == opp["customerid"]
        assert quote["ownerId"] == opp["ownerid"]


def test_clean_modified_timestamps_match_load_date_in_business_hours(clean_tables: Tables) -> None:
    modified = {
        "crm.systemuser": "modifiedon", "crm.account": "modifiedon", "crm.contact": "modifiedon",
        "crm.opportunity": "modifiedon", "cpq.product": "updatedAt", "cpq.price_list": "updatedAt",
        "cpq.price_list_item": "updatedAt", "cpq.quote": "updatedAt", "cpq.quote_line": "updatedAt",
        "cpq.quote_approval": "updatedAt",
    }  # fmt: skip
    for name, column in modified.items():
        for row in clean_tables[name]:
            stamp = row[column]
            assert day_of(stamp) == row["load_date"], (name, row["load_date"], stamp)
            hour = stamp.hour if isinstance(stamp, datetime) else int(stamp[11:13])
            assert 7 <= hour < 23
    # clean mode never emits two versions of one key in a partition
    for name, key in [("crm.opportunity", "opportunityid"), ("cpq.quote", "quoteId")]:
        pairs = [(r[key], r["load_date"]) for r in clean_tables[name]]
        assert len(pairs) == len(set(pairs))


# --------------------------------------------------------------------------- SCD2 events
def test_price_changes_and_renames_exist(clean_tables: Tables) -> None:
    items = history(clean_tables["cpq.price_list_item"], "priceListItemId")
    changed = [rows for rows in items.values() if len(rows) > 1]
    assert len(changed) >= 20
    for rows in changed:
        assert all(a["listPrice"] != b["listPrice"] for a, b in zip(rows, rows[1:], strict=False))
    change_days = {r["load_date"] for rows in changed for r in rows[1:]}
    assert len(change_days) >= 3

    names: dict[str, list[str]] = defaultdict(list)
    for product in clean_tables["cpq.product"]:
        names[product["productId"]].append(product["productName"])
    renamed = [n for n in names.values() if len(set(n)) > 1]
    assert len(renamed) >= 1


def test_annual_uplift_hits_every_price(tmp_path_factory: pytest.TempPathFactory) -> None:
    from q2c.generator import generate

    root = tmp_path_factory.mktemp("uplift")
    generate(date(2025, 12, 20), 20, 5, root)
    import polars as pl

    items = pl.read_parquet(root / "cpq" / "price_list_item" / "load_date=2026-01-01")
    assert items.height == 180  # first working day of the year: every item repriced


# --------------------------------------------------------------------------- currency
def test_opportunity_currency_matches_price_lists(
    clean_tables: Tables, opps: dict[str, dict[str, Any]], quotes: dict[str, dict[str, Any]]
) -> None:
    list_currency = {p["priceListId"]: p["currency"] for p in clean_tables["cpq.price_list"]}
    country_currency = {
        "United Kingdom": "GBP", "Ireland": "EUR", "Germany": "EUR",
        "France": "EUR", "Netherlands": "EUR", "United States": "USD",
    }  # fmt: skip
    accounts = latest(clean_tables["crm.account"], "accountid")
    assert {o["transactioncurrencyid"] for o in opps.values()} == {"GBP", "EUR", "USD"}
    for opp in opps.values():
        currency = opp["transactioncurrencyid"]
        assert currency == country_currency[accounts[opp["customerid"]]["address1_country"]]
        if currency == "GBP":
            assert opp["exchangerate"] == 1
        else:
            assert opp["exchangerate"] > 1
    for quote in quotes.values():
        assert (
            list_currency[quote["priceListId"]]
            == opps[quote["opportunityId"]]["transactioncurrencyid"]
        )


def test_exchange_rate_is_fixed_for_an_opportunitys_life(clean_tables: Tables) -> None:
    for rows in history(clean_tables["crm.opportunity"], "opportunityid").values():
        assert len({(r["transactioncurrencyid"], r["exchangerate"]) for r in rows}) == 1
