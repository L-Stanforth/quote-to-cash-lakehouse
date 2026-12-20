"""Tunable constants for the simulation.

I keep every "magic number" here so the shape of the data (volumes, win rate, how
often prices change) can be changed in one place without touching the logic.
"""

from __future__ import annotations

# --- people and accounts ---------------------------------------------------------
N_REPS = 25
N_MANAGERS = 4  # Sales Managers approve discounts above APPROVAL_THRESHOLD
N_INITIAL_ACCOUNTS = 300
NEW_ACCOUNT_PROBABILITY = 0.25  # per working day
CONTACTS_PER_ACCOUNT = (1, 3)

REP_TITLES = ("Sales Executive", "Senior Sales Executive", "Key Account Manager")
MANAGER_TITLE = "Sales Manager"
REGIONS = ("UK North", "UK South", "Ireland", "EMEA", "North America")

TITLE_CHANGE_PROBABILITY = 0.03  # per working day: a rep moves up the ladder
OWNER_CHANGE_PROBABILITY = 0.03  # per working day: an account changes owner

# --- opportunities -----------------------------------------------------------------
NEW_OPPS_PER_WORKDAY = (2, 3, 3, 4, 4, 5, 6)  # sampled uniformly, so mean is about 3.8
WIN_PROBABILITY = 0.35
EARLY_LOSS_SHARE = 0.35  # share of losses that never reach the Propose stage
CYCLE_DAYS = (24, 80)  # planned calendar days from creation to close
EARLY_LOSS_CYCLE_DAYS = (20, 40)

# --- quotes ------------------------------------------------------------------------
APPROVAL_THRESHOLD = 20.0  # a line discount strictly above this needs approval
AGGRESSIVE_QUOTE_SHARE = 0.30  # quotes where some lines are discounted beyond the threshold
APPROVAL_REJECT_PROBABILITY = 0.25
MAX_APPROVAL_REJECTIONS = 2  # after this many rejections the next decision is an approval
CUSTOMER_REVISION_PROBABILITY = 0.04  # per working day while a quote sits Approved
MAX_QUOTE_VERSIONS = 4
QUOTE_VALIDITY_DAYS = 60
LINES_PER_QUOTE = (1, 6)
MAX_DISCOUNT = 35.0

# --- SCD2 change events ------------------------------------------------------------
MONTHLY_REPRICE_PRODUCTS = (4, 8)  # first working day of each month
MID_MONTH_REPRICE_PRODUCTS = (2, 3)  # first working day on or after the 15th
RENAME_DAY_OF_MONTH = 20  # one product renamed on the first working day on or after this
ANNUAL_UPLIFT = 0.03  # applied to every price on the first working day of January

# --- currencies --------------------------------------------------------------------
# Units of currency per 1 GBP. Fixed rather than drifting: the rate is captured on each
# opportunity at creation, so a constant table keeps the model easy to reason about.
CURRENCY_RATES = {"GBP": 1.0, "EUR": 1.17, "USD": 1.27}

# --- timing and jitter -------------------------------------------------------------
JITTER_MINUTES = (1, 30)  # a follow-on event later the same day
DEVELOP_GAP_DAYS = (4, 7)  # creation to Develop
PROPOSE_MIN_GAP_AFTER_DEVELOP = 3
PROPOSE_CYCLE_FRACTION = (0.4, 0.6)  # Propose happens this far through the planned cycle

# --- values and prices -------------------------------------------------------------
ESTIMATE_LOGNORMAL = (10.6, 0.7)  # mu, sigma of the GBP-scale estimated value
ESTIMATE_CLAMP_GBP = (5_000, 400_000)
REPRICE_DIRECTIONS = (-1, 1, 1, 1)  # sampled uniformly, so rises are three times as likely
REPRICE_MAGNITUDE = (0.02, 0.10)

# --- discounts ---------------------------------------------------------------------
STANDARD_DISCOUNTS = (0, 0, 5, 5, 10, 10, 15, 20)  # sampled uniformly
AGGRESSIVE_LINE_SHARE = 0.6  # of lines on an aggressive quote
AGGRESSIVE_DISCOUNT_MIN = 21.0
REJECTION_DISCOUNT_CUT = (5.0, 15.0)  # points taken off after a rejected approval
REVISION_QTY_CHANGE_SHARE = 0.5
REVISION_QTY_DELTA = (-2, 3)
REVISION_DISCOUNT_NUDGES = (-5.0, 0.0, 0.0, 5.0)

# --- synthetic account names -------------------------------------------------------
# Invented tokens so no account can be mistaken for a real company.
ACCOUNT_NAME_PREFIXES = (
    "Brindlecott", "Harrowmere", "Quillfield", "Tarnwick", "Oxenbrook", "Velmoor",
    "Dunhallow", "Fennimore", "Galdwick", "Hesperby", "Ironvale", "Jessamoor",
    "Kettlebourne", "Lorrimer", "Marlowick", "Nethercombe", "Ostrander", "Pennyfold",
    "Quenby", "Ravensholt", "Stonemarsh", "Thistlegate", "Umberley", "Vantroy",
    "Wexcombe", "Yarrowdale", "Zelmont", "Ashgrove", "Bexmoor", "Corlington",
    "Dalbury", "Elmstead", "Fallowby", "Grenmoor", "Holloway Vane", "Ivelchester",
    "Juniper Reach", "Kingsmoor", "Larkhaven", "Mereford", "Northwold", "Oakhurst Vale",
    "Pellham", "Rushmoor", "Saltermere", "Tolbury", "Underhill Gate", "Westerleigh",
    "Yelverton", "Zanthorpe",
)  # fmt: skip
ACCOUNT_NAME_SUFFIXES = (
    "Works", "Industries", "Systems", "Dynamics", "Engineering", "Holdings",
    "Fabrication", "Process Ltd", "Automation Group", "Manufacturing",
)  # fmt: skip
