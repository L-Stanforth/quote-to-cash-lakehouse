"""Day-by-day simulation of the CRM and CPQ systems.

``Simulation.step(day)`` advances the world by one day and returns the rows that were
created or changed that day, per source table. Each returned row is the *full* current
state of that entity with an updated modified timestamp, which is how a real
change-data extract looks (and what the dbt snapshots will consume later).

Design notes
------------
* Everything is driven by one ``random.Random(seed)`` and one seeded Faker instance, and
  state is only ever walked forwards day by day. Nothing looks ahead, so a day's output
  depends only on the seed and on the days before it, never on how many days are
  requested in total.
* I never iterate a ``set``. String hashing is randomised per process, which would quietly
  break reproducibility. Dicts keep insertion order, so they are safe.
* Weekends are quiet: no sales activity and no reference-data changes.
"""

from __future__ import annotations

import logging
import random
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

from faker import Faker

from q2c.generator import config as cfg
from q2c.generator.catalogue import (
    CATALOGUE,
    COUNTRIES,
    COUNTRY_CURRENCY,
    INDUSTRIES,
    JOB_TITLES,
    PROJECT_PHRASES,
)
from q2c.ingest.schemas import SOURCE_SCHEMAS

logger = logging.getLogger(__name__)

Row = dict[str, Any]
TableKey = tuple[str, str]


# --------------------------------------------------------------------------- helpers
def is_workday(day: date) -> bool:
    """Monday to Friday. I don't model bank holidays."""
    return day.weekday() < 5


def next_workday(day: date) -> date:
    """``day`` itself if it is a working day, otherwise the following Monday."""
    while not is_workday(day):
        day += timedelta(days=1)
    return day


def add_workdays(day: date, n: int) -> date:
    """Move forward ``n`` working days (weekends skipped)."""
    for _ in range(n):
        day = next_workday(day + timedelta(days=1))
    return day


def iso(moment: datetime) -> str:
    """CPQ-style ISO 8601 timestamp, e.g. ``2025-01-06T09:14:00Z``."""
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]", "", text.lower())


_GEN_SUFFIX = re.compile(r" Gen(\d+)$")


def _next_generation_name(name: str) -> str:
    """'HMI Panel 10in' -> 'HMI Panel 10in Gen2' -> '... Gen3'."""
    match = _GEN_SUFFIX.search(name)
    if match:
        return _GEN_SUFFIX.sub(f" Gen{int(match.group(1)) + 1}", name)
    return f"{name} Gen2"


@dataclass
class OppPlan:
    """Hidden plan for an opportunity (not part of any bronze table).

    The outcome and the stage dates are decided when the opportunity is created, using
    only the RNG, so the plan never depends on future days.
    """

    will_win: bool
    develop_on: date
    propose_on: date | None  # None means it is lost before a quote is ever raised
    close_on: date
    quote_number: str | None = None
    current_quote: str | None = None
    rejections: int = 0


@dataclass
class QuoteMeta:
    """Hidden workflow state for one quote version."""

    needs_approval: bool
    due: date  # earliest day the next workflow step can happen
    approval_id: str | None = None


# --------------------------------------------------------------------------- simulation
class Simulation:
    """In-memory model of both source systems, advanced one day at a time."""

    def __init__(self, start: date, seed: int) -> None:
        """Set up an empty world that will be populated on the first ``step(start)``."""
        self.start = start
        self.rng = random.Random(seed)
        self.fake = Faker("en_GB")
        self.fake.seed_instance(seed)
        self._days_done = 0

        # CRM state
        self.users: dict[str, Row] = {}
        self.accounts: dict[str, Row] = {}
        self.contacts: dict[str, Row] = {}
        self.contacts_by_account: dict[str, list[str]] = {}
        self.opps: dict[str, Row] = {}
        self.plans: dict[str, OppPlan] = {}
        self.open_opps: list[str] = []
        # CPQ state
        self.products: dict[str, Row] = {}
        self.price_lists: dict[str, Row] = {}
        self.price_list_by_currency: dict[str, str] = {}
        self.price_items: dict[tuple[str, str], Row] = {}
        self.quotes: dict[str, Row] = {}
        self.qmeta: dict[str, QuoteMeta] = {}
        self.lines_by_quote: dict[str, list[Row]] = {}
        self.approvals: dict[str, Row] = {}

        self._emails: set[str] = set()  # membership only, never iterated
        self._company_names: set[str] = set()  # likewise
        self._account_seq = 0
        self._quote_seq = 0
        self._out: dict[TableKey, dict[str, Row]] = {}

        # When the last SCD2 change events fired, so each fires once per month.
        self._last_reprice_month: tuple[int, int] | None = (start.year, start.month)
        self._last_mid_month: tuple[int, int] | None = (
            (start.year, start.month) if start.day >= 15 else None
        )
        self._last_rename_month: tuple[int, int] | None = (
            (start.year, start.month) if start.day >= cfg.RENAME_DAY_OF_MONTH else None
        )
        self._last_uplift_year = start.year

    # ------------------------------------------------------------------ public API
    def step(self, day: date) -> dict[TableKey, list[Row]]:
        """Advance one day and return the changed rows for every source table."""
        expected = self.start + timedelta(days=self._days_done)
        if day != expected:
            raise ValueError(f"Days must be simulated in order: expected {expected}, got {day}")
        self._out = {key: {} for key in SOURCE_SCHEMAS}

        if self._days_done == 0:
            self._load_reference_data(day)
        self._days_done += 1

        if is_workday(day):
            self._reference_changes(day)
            self._grow_accounts(day)
            self._advance_opportunities(day)
            self._open_opportunities(day)

        return {key: list(rows.values()) for key, rows in self._out.items()}

    # ------------------------------------------------------------------ small utilities
    def _uuid(self) -> str:
        """A v4-shaped UUID drawn from the seeded RNG, so ids are reproducible."""
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _ts(self, day: date, lo: int = 9, hi: int = 16) -> datetime:
        """A random UTC timestamp inside business hours on ``day``."""
        return datetime(
            day.year,
            day.month,
            day.day,
            self.rng.randint(lo, hi),
            self.rng.randint(0, 59),
            self.rng.randint(0, 59),
            tzinfo=UTC,
        )

    def _after(self, moment: datetime) -> datetime:
        """A little later the same day (at most 30 minutes, so still before 23:00)."""
        return moment + timedelta(minutes=self.rng.randint(*cfg.JITTER_MINUTES))

    def _save(self, key: TableKey, entity_id: str, row: Row) -> None:
        """Record the row's current state in today's output.

        If the same entity changes twice in one day only its final state is emitted, so a
        clean partition never contains two versions of the same key.
        """
        self._out[key][entity_id] = dict(row)

    def _managers(self) -> list[str]:
        return [uid for uid, u in self.users.items() if u["title"] == cfg.MANAGER_TITLE]

    # ------------------------------------------------------------------ reference data
    def _load_reference_data(self, day: date) -> None:
        """Day 1: the initial load of users, catalogue, price lists and accounts."""
        for index in range(cfg.N_REPS):
            self._create_user(day, manager=index < cfg.N_MANAGERS)
        self._create_catalogue(day)
        for _ in range(cfg.N_INITIAL_ACCOUNTS):
            self._create_account(day)

    def _create_user(self, day: date, manager: bool) -> None:
        first, last = self.fake.first_name(), self.fake.last_name()
        local = f"{_slug(first)}.{_slug(last)}"
        email, suffix = f"{local}@q2c-demo.example", 1
        while email in self._emails:
            suffix += 1
            email = f"{local}{suffix}@q2c-demo.example"
        self._emails.add(email)

        stamp = self._ts(day)
        row: Row = {
            "systemuserid": self._uuid(),
            "fullname": f"{first} {last}",
            "internalemailaddress": email,
            "title": cfg.MANAGER_TITLE if manager else self.rng.choice(cfg.REP_TITLES[:2]),
            "businessunitname": self.rng.choice(cfg.REGIONS),
            "isdisabled": False,
            "createdon": stamp,
            "modifiedon": stamp,
        }
        self.users[row["systemuserid"]] = row
        self._save(("crm", "systemuser"), row["systemuserid"], row)

    def _create_catalogue(self, day: date) -> None:
        stamp = iso(self._ts(day, 8, 8))
        for currency in cfg.CURRENCY_RATES:
            row: Row = {
                "priceListId": self._uuid(),
                "priceListName": f"Standard {currency}",
                "currency": currency,
                "isActive": True,
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            self.price_lists[row["priceListId"]] = row
            self.price_list_by_currency[currency] = row["priceListId"]
            self._save(("cpq", "price_list"), row["priceListId"], row)

        for spec in CATALOGUE:
            product: Row = {
                "productId": self._uuid(),
                "sku": spec.sku,
                "productName": spec.name,
                "productFamily": spec.family,
                "unitOfMeasure": spec.unit,
                "isActive": True,
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            self.products[product["productId"]] = product
            self._save(("cpq", "product"), product["productId"], product)
            for currency, rate in cfg.CURRENCY_RATES.items():
                price_list_id = self.price_list_by_currency[currency]
                item: Row = {
                    "priceListItemId": self._uuid(),
                    "priceListId": price_list_id,
                    "productId": product["productId"],
                    "listPrice": round(spec.gbp_price * rate, 2),
                    "createdAt": stamp,
                    "updatedAt": stamp,
                }
                self.price_items[(price_list_id, product["productId"])] = item
                self._save(("cpq", "price_list_item"), item["priceListItemId"], item)

    def _company_name(self) -> str:
        """An invented, unique company name (never a real firm)."""
        for _ in range(50):
            name = (
                f"{self.rng.choice(cfg.ACCOUNT_NAME_PREFIXES)} "
                f"{self.rng.choice(cfg.ACCOUNT_NAME_SUFFIXES)}"
            )
            if name not in self._company_names:
                break
        else:
            name = f"{name} {self._account_seq}"
        self._company_names.add(name)
        return name

    def _create_account(self, day: date) -> None:
        weights = [weight for _, _, weight, _ in COUNTRIES]
        country, _, _, cities = self.rng.choices(COUNTRIES, weights=weights)[0]
        self._account_seq += 1
        stamp = self._ts(day)
        row: Row = {
            "accountid": self._uuid(),
            "name": self._company_name(),
            "accountnumber": f"ACC-{self._account_seq:06d}",
            "industrycode": self.rng.choice(INDUSTRIES),
            "address1_city": self.rng.choice(cities),
            "address1_country": country,
            "ownerid": self.rng.choice(list(self.users)),
            "statecode": 0,
            "createdon": stamp,
            "modifiedon": stamp,
        }
        self.accounts[row["accountid"]] = row
        self.contacts_by_account[row["accountid"]] = []
        self._save(("crm", "account"), row["accountid"], row)

        domain = f"{_slug(row['name'])}.example"
        for _ in range(self.rng.randint(*cfg.CONTACTS_PER_ACCOUNT)):
            first, last = self.fake.first_name(), self.fake.last_name()
            contact_stamp = self._after(stamp)
            contact: Row = {
                "contactid": self._uuid(),
                "parentcustomerid": row["accountid"],
                "firstname": first,
                "lastname": last,
                "emailaddress1": f"{_slug(first)}.{_slug(last)}@{domain}",
                "jobtitle": self.rng.choice(JOB_TITLES),
                "statecode": 0,
                "createdon": contact_stamp,
                "modifiedon": contact_stamp,
            }
            self.contacts[contact["contactid"]] = contact
            self.contacts_by_account[row["accountid"]].append(contact["contactid"])
            self._save(("crm", "contact"), contact["contactid"], contact)

    # ------------------------------------------------------------------ SCD2 change events
    def _reference_changes(self, day: date) -> None:
        """Price changes, product renames, rep promotions and account owner moves.

        These are the events that give the dbt snapshots something to track.
        """
        month = (day.year, day.month)
        if day.month == 1 and day.year != self._last_uplift_year:
            self._last_uplift_year = day.year
            self._last_reprice_month = month
            self._annual_uplift(day)
        elif month != self._last_reprice_month:
            self._last_reprice_month = month
            self._reprice(day, self.rng.randint(*cfg.MONTHLY_REPRICE_PRODUCTS))
        if day.day >= 15 and month != self._last_mid_month:
            self._last_mid_month = month
            self._reprice(day, self.rng.randint(*cfg.MID_MONTH_REPRICE_PRODUCTS))
        if day.day >= cfg.RENAME_DAY_OF_MONTH and month != self._last_rename_month:
            self._last_rename_month = month
            self._rename_product(day)

        if self.rng.random() < cfg.TITLE_CHANGE_PROBABILITY:
            self._promote_rep(day)
        if self.rng.random() < cfg.OWNER_CHANGE_PROBABILITY:
            self._move_account_owner(day)

    def _set_price(self, item: Row, new_price: float, stamp: str) -> None:
        if new_price == item["listPrice"]:
            new_price = round(new_price + 1.0, 2)  # make sure a change really is a change
        item["listPrice"] = new_price
        item["updatedAt"] = stamp
        self._save(("cpq", "price_list_item"), item["priceListItemId"], item)

    def _reprice(self, day: date, n_products: int) -> None:
        # Early morning, so quotes raised later the same day pick up the new price.
        stamp = iso(self._ts(day, 8, 8))
        for product_id in self.rng.sample(list(self.products), n_products):
            factor = 1 + self.rng.choice(cfg.REPRICE_DIRECTIONS) * self.rng.uniform(
                *cfg.REPRICE_MAGNITUDE
            )
            for price_list_id in self.price_lists:
                item = self.price_items[(price_list_id, product_id)]
                self._set_price(item, round(item["listPrice"] * factor, 2), stamp)

    def _annual_uplift(self, day: date) -> None:
        stamp = iso(self._ts(day, 8, 8))
        for item in self.price_items.values():
            self._set_price(item, round(item["listPrice"] * (1 + cfg.ANNUAL_UPLIFT), 2), stamp)

    def _rename_product(self, day: date) -> None:
        product = self.products[self.rng.choice(list(self.products))]
        product["productName"] = _next_generation_name(product["productName"])
        product["updatedAt"] = iso(self._ts(day, 8, 8))
        self._save(("cpq", "product"), product["productId"], product)

    def _promote_rep(self, day: date) -> None:
        ladder = cfg.REP_TITLES
        candidates = [
            uid
            for uid, user in self.users.items()
            if user["title"] in ladder and user["title"] != ladder[-1]
        ]
        if not candidates:
            return
        user = self.users[self.rng.choice(candidates)]
        user["title"] = ladder[ladder.index(user["title"]) + 1]
        user["modifiedon"] = self._ts(day)
        self._save(("crm", "systemuser"), user["systemuserid"], user)

    def _move_account_owner(self, day: date) -> None:
        account = self.accounts[self.rng.choice(list(self.accounts))]
        others = [uid for uid in self.users if uid != account["ownerid"]]
        account["ownerid"] = self.rng.choice(others)
        account["modifiedon"] = self._ts(day)
        self._save(("crm", "account"), account["accountid"], account)

    # ------------------------------------------------------------------ accounts
    def _grow_accounts(self, day: date) -> None:
        if self.rng.random() < cfg.NEW_ACCOUNT_PROBABILITY:
            self._create_account(day)

    # ------------------------------------------------------------------ opportunities
    def _open_opportunities(self, day: date) -> None:
        account_ids = list(self.accounts)
        for _ in range(self.rng.choice(cfg.NEW_OPPS_PER_WORKDAY)):
            account = self.accounts[self.rng.choice(account_ids)]
            stamp = self._ts(day)
            plan = self._plan_opportunity(day)
            currency = COUNTRY_CURRENCY[account["address1_country"]]
            rate = cfg.CURRENCY_RATES[currency]  # captured now and never changed
            row: Row = {
                "opportunityid": self._uuid(),
                "name": f"{account['name']} - {self.rng.choice(PROJECT_PHRASES)}",
                "customerid": account["accountid"],
                "parentcontactid": self.rng.choice(self.contacts_by_account[account["accountid"]]),
                "ownerid": account["ownerid"],
                "stepname": "1-Qualify",
                "statecode": 0,
                "transactioncurrencyid": currency,
                "exchangerate": self._rate(rate),
                "estimatedvalue": self._money(self._estimated_value() * rate),
                "estimatedclosedate": plan.close_on,
                "actualvalue": None,
                "actualclosedate": None,
                "createdon": stamp,
                "modifiedon": stamp,
            }
            self.opps[row["opportunityid"]] = row
            self.plans[row["opportunityid"]] = plan
            self.open_opps.append(row["opportunityid"])
            self._save(("crm", "opportunity"), row["opportunityid"], row)

    def _estimated_value(self) -> int:
        """A GBP-scale estimate; converted to the transaction currency by the caller."""
        value = self.rng.lognormvariate(*cfg.ESTIMATE_LOGNORMAL)
        low, high = cfg.ESTIMATE_CLAMP_GBP
        return int(round(min(max(value, low), high), -2))

    @staticmethod
    def _rate(rate: float) -> Decimal:
        return Decimal(str(rate)).quantize(Decimal("0.0000000001"))

    @staticmethod
    def _money(amount: int | float | Decimal) -> Decimal:
        return Decimal(str(amount)).quantize(Decimal("0.01"))

    def _plan_opportunity(self, day: date) -> OppPlan:
        """Decide the outcome and stage dates up front (weekend dates roll to Monday)."""
        will_win = self.rng.random() < cfg.WIN_PROBABILITY
        early_loss = not will_win and self.rng.random() < cfg.EARLY_LOSS_SHARE
        develop_gap = self.rng.randint(*cfg.DEVELOP_GAP_DAYS)
        if early_loss:
            cycle = self.rng.randint(*cfg.EARLY_LOSS_CYCLE_DAYS)
            propose_gap = None
        else:
            cycle = self.rng.randint(*cfg.CYCLE_DAYS)
            propose_gap = max(
                develop_gap + cfg.PROPOSE_MIN_GAP_AFTER_DEVELOP,
                int(cycle * self.rng.uniform(*cfg.PROPOSE_CYCLE_FRACTION)),
            )

        def on(gap: int) -> date:
            return next_workday(day + timedelta(days=gap))

        return OppPlan(
            will_win=will_win,
            develop_on=on(develop_gap),
            propose_on=None if propose_gap is None else on(propose_gap),
            close_on=on(cycle),
        )

    def _advance_opportunities(self, day: date) -> None:
        for opp_id in list(self.open_opps):
            self._advance_opportunity(day, self.opps[opp_id], self.plans[opp_id])
        self.open_opps = [oid for oid in self.open_opps if self.opps[oid]["statecode"] == 0]

    def _advance_opportunity(self, day: date, opp: Row, plan: OppPlan) -> None:
        """Take at most one step for this opportunity today."""
        step = opp["stepname"]
        if step == "1-Qualify":
            if day >= plan.develop_on:
                opp["stepname"] = "2-Develop"
                opp["modifiedon"] = self._ts(day)
                self._save(("crm", "opportunity"), opp["opportunityid"], opp)
        elif step == "2-Develop":
            if plan.propose_on is not None and day >= plan.propose_on:
                self._enter_propose(day, opp, plan)
            elif plan.propose_on is None and day >= plan.close_on:
                self._close_opportunity(day, opp, self._ts(day), won=False, value=None)
        elif step == "3-Propose":
            self._advance_quote_flow(day, opp, plan)

    def _close_opportunity(
        self, day: date, opp: Row, stamp: datetime, won: bool, value: Decimal | None
    ) -> None:
        opp["stepname"] = "4-Close"
        opp["statecode"] = 1 if won else 2
        opp["actualclosedate"] = day
        opp["actualvalue"] = value
        opp["modifiedon"] = stamp
        self._save(("crm", "opportunity"), opp["opportunityid"], opp)

    # ------------------------------------------------------------------ quotes
    def _enter_propose(self, day: date, opp: Row, plan: OppPlan) -> None:
        t = self._ts(day)
        account = self.accounts[opp["customerid"]]
        price_list_id = self.price_list_by_currency[COUNTRY_CURRENCY[account["address1_country"]]]

        aggressive = self.rng.random() < cfg.AGGRESSIVE_QUOTE_SHARE
        n_lines = self.rng.randint(*cfg.LINES_PER_QUOTE)
        specs: list[tuple[str, int, float]] = []
        for product_id in self.rng.sample(list(self.products), n_lines):
            family = self.products[product_id]["productFamily"]
            qty_range = next(s.qty_range for s in CATALOGUE if s.family == family)
            specs.append(
                (
                    product_id,
                    self.rng.randint(*qty_range),
                    self._initial_discount(aggressive),
                )
            )

        self._quote_seq += 1
        plan.quote_number = f"Q-{self._quote_seq:06d}"
        quote = self._create_quote_version(
            day, self._after(t), opp, plan.quote_number, 1, price_list_id, specs
        )
        plan.current_quote = quote["quoteId"]

        opp["stepname"] = "3-Propose"
        # Once there is a priced quote the rep re-estimates the deal from it.
        opp["estimatedvalue"] = self._quote_total(quote["quoteId"])
        opp["modifiedon"] = t
        self._save(("crm", "opportunity"), opp["opportunityid"], opp)

    def _initial_discount(self, aggressive: bool) -> float:
        if aggressive and self.rng.random() < cfg.AGGRESSIVE_LINE_SHARE:
            return round(self.rng.uniform(cfg.AGGRESSIVE_DISCOUNT_MIN, cfg.MAX_DISCOUNT), 1)
        return float(self.rng.choice(cfg.STANDARD_DISCOUNTS))

    def _create_quote_version(
        self,
        day: date,
        stamp: datetime,
        opp: Row,
        number: str,
        version: int,
        price_list_id: str,
        specs: list[tuple[str, int, float]],
    ) -> Row:
        """Create a Draft quote version and its (immutable) lines."""
        text = iso(stamp)
        quote: Row = {
            "quoteId": self._uuid(),
            "quoteNumber": number,
            "version": version,
            "opportunityId": opp["opportunityid"],
            "accountId": opp["customerid"],
            "ownerId": opp["ownerid"],
            "priceListId": price_list_id,
            "status": "Draft",
            "quoteDate": day.isoformat(),
            "expiryDate": (day + timedelta(days=cfg.QUOTE_VALIDITY_DAYS)).isoformat(),
            "createdAt": text,
            "updatedAt": text,
        }
        lines: list[Row] = []
        for number_on_quote, (product_id, qty, discount) in enumerate(specs, start=1):
            # List price comes from whatever the price list says on the quote date.
            list_price = self.price_items[(price_list_id, product_id)]["listPrice"]
            line: Row = {
                "quoteLineId": self._uuid(),
                "quoteId": quote["quoteId"],
                "lineNumber": number_on_quote,
                "productId": product_id,
                "quantity": qty,
                "listPrice": list_price,
                "discountPercent": discount,
                "netPrice": round(qty * list_price * (1 - discount / 100), 2),
                "createdAt": text,
                "updatedAt": text,
            }
            lines.append(line)
            self._save(("cpq", "quote_line"), line["quoteLineId"], line)

        self.quotes[quote["quoteId"]] = quote
        self.lines_by_quote[quote["quoteId"]] = lines
        self.qmeta[quote["quoteId"]] = QuoteMeta(
            needs_approval=any(d > cfg.APPROVAL_THRESHOLD for _, _, d in specs),
            due=add_workdays(day, 1),
        )
        self._save(("cpq", "quote"), quote["quoteId"], quote)
        return quote

    def _quote_total(self, quote_id: str) -> Decimal:
        total = sum(
            (Decimal(str(line["netPrice"])) for line in self.lines_by_quote[quote_id]), Decimal(0)
        )
        return total.quantize(Decimal("0.01"))

    def _advance_quote_flow(self, day: date, opp: Row, plan: OppPlan) -> None:
        """Move the current quote version (and so the opportunity) one step on."""
        assert plan.current_quote is not None
        quote = self.quotes[plan.current_quote]
        meta = self.qmeta[plan.current_quote]
        status = quote["status"]
        approval_pending = status == "Submitted" and meta.needs_approval

        # Closing takes priority once the planned close date has been reached.
        if day >= plan.close_on:
            if plan.will_win and status == "Approved":
                self._accept(day, opp, plan, quote)
                return
            if not plan.will_win and not approval_pending:
                self._lose(day, opp, quote)
                return

        if status == "Draft" and day >= meta.due:
            self._submit(day, quote, meta)
        elif status == "Submitted" and day >= meta.due:
            self._decide(day, plan, quote, meta)
        elif status == "Rejected" and day >= meta.due:
            self._revise(day, opp, plan, reason="rejected")
        elif (
            status == "Approved"
            and day < plan.close_on
            and quote["version"] < cfg.MAX_QUOTE_VERSIONS
            and self.rng.random() < cfg.CUSTOMER_REVISION_PROBABILITY
        ):
            self._revise(day, opp, plan, reason="customer")

    def _submit(self, day: date, quote: Row, meta: QuoteMeta) -> None:
        t = self._ts(day)
        quote["status"] = "Submitted"
        quote["updatedAt"] = iso(t)
        self._save(("cpq", "quote"), quote["quoteId"], quote)

        if not meta.needs_approval:
            meta.due = add_workdays(day, 1)
            return
        owner = quote["ownerId"]
        managers = [m for m in self._managers() if m != owner] or self._managers()
        lines = self.lines_by_quote[quote["quoteId"]]
        approval: Row = {
            "approvalId": self._uuid(),
            "quoteId": quote["quoteId"],
            "approverId": self.rng.choice(managers),
            "maxDiscountPercent": max(line["discountPercent"] for line in lines),
            "decision": "Pending",
            "requestedAt": iso(t),
            "decidedAt": None,
            "createdAt": iso(t),
            "updatedAt": iso(t),
        }
        meta.approval_id = approval["approvalId"]
        meta.due = add_workdays(day, self.rng.randint(1, 3))
        self.approvals[approval["approvalId"]] = approval
        self._save(("cpq", "quote_approval"), approval["approvalId"], approval)

    def _decide(self, day: date, plan: OppPlan, quote: Row, meta: QuoteMeta) -> None:
        t = self._ts(day)
        approved = True
        if meta.needs_approval:
            assert meta.approval_id is not None
            approved = (
                plan.rejections >= cfg.MAX_APPROVAL_REJECTIONS
                or self.rng.random() >= cfg.APPROVAL_REJECT_PROBABILITY
            )
            approval = self.approvals[meta.approval_id]
            approval["decision"] = "Approved" if approved else "Rejected"
            approval["decidedAt"] = iso(t)
            approval["updatedAt"] = iso(t)
            self._save(("cpq", "quote_approval"), approval["approvalId"], approval)

        quote["status"] = "Approved" if approved else "Rejected"
        quote["updatedAt"] = iso(self._after(t))
        self._save(("cpq", "quote"), quote["quoteId"], quote)
        if not approved:
            plan.rejections += 1
            meta.due = add_workdays(day, self.rng.randint(1, 2))

    def _revise(self, day: date, opp: Row, plan: OppPlan, reason: str) -> None:
        """Create the next version of the quote and supersede the old one."""
        assert plan.current_quote is not None and plan.quote_number is not None
        old = self.quotes[plan.current_quote]
        t = self._ts(day)
        old["status"] = "Superseded"
        old["updatedAt"] = iso(t)
        self._save(("cpq", "quote"), old["quoteId"], old)

        specs: list[tuple[str, int, float]] = []
        for line in self.lines_by_quote[old["quoteId"]]:
            qty, discount = line["quantity"], line["discountPercent"]
            if reason == "rejected":
                # The manager said no, so the rep pulls the big discounts down.
                if discount > cfg.APPROVAL_THRESHOLD:
                    discount = max(
                        0.0, round(discount - self.rng.uniform(*cfg.REJECTION_DISCOUNT_CUT), 1)
                    )
            else:
                if self.rng.random() < cfg.REVISION_QTY_CHANGE_SHARE:
                    qty = max(1, qty + self.rng.randint(*cfg.REVISION_QTY_DELTA))
                nudged = discount + self.rng.choice(cfg.REVISION_DISCOUNT_NUDGES)
                discount = min(cfg.MAX_DISCOUNT, max(0.0, round(nudged, 1)))
            specs.append((line["productId"], qty, discount))

        new = self._create_quote_version(
            day,
            t,
            opp,
            plan.quote_number,
            old["version"] + 1,
            old["priceListId"],
            specs,
        )
        plan.current_quote = new["quoteId"]

    def _accept(self, day: date, opp: Row, plan: OppPlan, quote: Row) -> None:
        t = self._ts(day)
        quote["status"] = "Accepted"
        quote["updatedAt"] = iso(t)
        self._save(("cpq", "quote"), quote["quoteId"], quote)
        self._close_opportunity(
            day, opp, self._after(t), won=True, value=self._quote_total(quote["quoteId"])
        )

    def _lose(self, day: date, opp: Row, quote: Row) -> None:
        t = self._ts(day)
        if quote["status"] in ("Draft", "Submitted", "Approved"):
            expired = day >= date.fromisoformat(quote["expiryDate"])
            quote["status"] = "Expired" if expired else "Rejected"
            quote["updatedAt"] = iso(t)
            self._save(("cpq", "quote"), quote["quoteId"], quote)
        self._close_opportunity(day, opp, self._after(t), won=False, value=None)
