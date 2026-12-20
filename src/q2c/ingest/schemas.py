"""Bronze layer contract: the exact Arrow schema of every source table.

The generator must produce these columns, and dbt sources read them. Keeping the
contract in one place means a schema change shows up as a failing test rather than
a silent break downstream.

The two source systems deliberately use different conventions, as real ones do:

* CRM (Dynamics-style): lowercase column names (``accountid``, ``modifiedon``),
  native timestamps and fixed-point money (``decimal(19,4)``).
* CPQ (DealHub-style): camelCase names (``quoteId``, ``updatedAt``), timestamps and
  dates as ISO 8601 strings, and money as floats, as you'd get from a JSON API.

Standardising these is the job of the dbt staging layer, not the generator.
"""

from __future__ import annotations

import pyarrow as pa

TS_UTC = pa.timestamp("us", tz="UTC")
MONEY = pa.decimal128(19, 4)

# Metadata columns added by the bronze writer, never by the generator.
METADATA_FIELDS: list[pa.Field] = [
    pa.field("_loaded_at", TS_UTC, nullable=False),
    pa.field("_batch_id", pa.string(), nullable=False),
]

# --------------------------------------------------------------------------- CRM

ACCOUNT = pa.schema(
    [
        ("accountid", pa.string()),
        ("name", pa.string()),
        ("accountnumber", pa.string()),
        ("industrycode", pa.string()),
        ("address1_city", pa.string()),
        ("address1_country", pa.string()),
        ("ownerid", pa.string()),  # systemuser.systemuserid
        ("statecode", pa.int32()),  # 0 = Active, 1 = Inactive
        ("createdon", TS_UTC),
        ("modifiedon", TS_UTC),
    ]
)

CONTACT = pa.schema(
    [
        ("contactid", pa.string()),
        ("parentcustomerid", pa.string()),  # account.accountid
        ("firstname", pa.string()),
        ("lastname", pa.string()),
        ("emailaddress1", pa.string()),
        ("jobtitle", pa.string()),
        ("statecode", pa.int32()),  # 0 = Active, 1 = Inactive
        ("createdon", TS_UTC),
        ("modifiedon", TS_UTC),
    ]
)

SYSTEMUSER = pa.schema(
    [
        ("systemuserid", pa.string()),
        ("fullname", pa.string()),
        ("internalemailaddress", pa.string()),
        ("title", pa.string()),
        ("businessunitname", pa.string()),  # sales region
        ("isdisabled", pa.bool_()),
        ("createdon", TS_UTC),
        ("modifiedon", TS_UTC),
    ]
)

OPPORTUNITY = pa.schema(
    [
        ("opportunityid", pa.string()),
        ("name", pa.string()),
        ("customerid", pa.string()),  # account.accountid
        ("parentcontactid", pa.string()),  # contact.contactid
        ("ownerid", pa.string()),  # systemuser.systemuserid
        ("stepname", pa.string()),  # 1-Qualify, 2-Develop, 3-Propose, 4-Close
        ("statecode", pa.int32()),  # 0 = Open, 1 = Won, 2 = Lost
        # Money columns below are in the transaction currency. As in Dynamics, the
        # exchange rate is units of transaction currency per 1 unit of the base
        # currency (GBP), captured when the record is created, so
        # value_gbp = value / exchangerate.
        ("transactioncurrencyid", pa.string()),  # ISO code: GBP, EUR, USD
        ("exchangerate", pa.decimal128(19, 10)),
        ("estimatedvalue", MONEY),
        ("estimatedclosedate", pa.date32()),
        ("actualvalue", MONEY),  # null until won
        ("actualclosedate", pa.date32()),  # null until closed
        ("createdon", TS_UTC),
        ("modifiedon", TS_UTC),
    ]
)

# --------------------------------------------------------------------------- CPQ

PRODUCT = pa.schema(
    [
        ("productId", pa.string()),
        ("sku", pa.string()),
        ("productName", pa.string()),
        ("productFamily", pa.string()),
        ("unitOfMeasure", pa.string()),
        ("isActive", pa.bool_()),
        ("createdAt", pa.string()),  # ISO 8601, e.g. 2025-01-01T09:30:00Z
        ("updatedAt", pa.string()),
    ]
)

PRICE_LIST = pa.schema(
    [
        ("priceListId", pa.string()),
        ("priceListName", pa.string()),
        ("currency", pa.string()),  # GBP, EUR, USD
        ("isActive", pa.bool_()),
        ("createdAt", pa.string()),
        ("updatedAt", pa.string()),
    ]
)

PRICE_LIST_ITEM = pa.schema(
    [
        ("priceListItemId", pa.string()),
        ("priceListId", pa.string()),  # price_list.priceListId
        ("productId", pa.string()),  # product.productId
        ("listPrice", pa.float64()),
        ("createdAt", pa.string()),
        ("updatedAt", pa.string()),
    ]
)

QUOTE = pa.schema(
    [
        ("quoteId", pa.string()),  # one id per version
        ("quoteNumber", pa.string()),  # shared across versions, e.g. Q-000123
        ("version", pa.int32()),  # 1, 2, 3...
        ("opportunityId", pa.string()),  # CRM opportunity.opportunityid
        ("accountId", pa.string()),  # CRM account.accountid
        ("ownerId", pa.string()),  # CRM systemuser.systemuserid
        ("priceListId", pa.string()),  # price_list.priceListId
        # Draft, Submitted, Approved, Rejected, Accepted, Superseded, Expired
        ("status", pa.string()),
        ("quoteDate", pa.string()),  # YYYY-MM-DD
        ("expiryDate", pa.string()),  # YYYY-MM-DD
        ("createdAt", pa.string()),
        ("updatedAt", pa.string()),
    ]
)

QUOTE_LINE = pa.schema(
    [
        ("quoteLineId", pa.string()),
        ("quoteId", pa.string()),  # quote.quoteId
        ("lineNumber", pa.int32()),
        ("productId", pa.string()),  # product.productId
        ("quantity", pa.int32()),
        ("listPrice", pa.float64()),  # copied from price_list_item at quote time
        ("discountPercent", pa.float64()),  # 0-100
        ("netPrice", pa.float64()),  # quantity * listPrice * (1 - discountPercent / 100)
        ("createdAt", pa.string()),
        ("updatedAt", pa.string()),
    ]
)

QUOTE_APPROVAL = pa.schema(
    [
        ("approvalId", pa.string()),
        ("quoteId", pa.string()),  # quote.quoteId
        ("approverId", pa.string()),  # CRM systemuser.systemuserid
        ("maxDiscountPercent", pa.float64()),  # highest line discount on the quote
        ("decision", pa.string()),  # Pending, Approved, Rejected
        ("requestedAt", pa.string()),
        ("decidedAt", pa.string()),  # null while Pending
        ("createdAt", pa.string()),
        ("updatedAt", pa.string()),
    ]
)

# (system, table) -> schema. Order here is the order tables are written.
SOURCE_SCHEMAS: dict[tuple[str, str], pa.Schema] = {
    ("crm", "systemuser"): SYSTEMUSER,
    ("crm", "account"): ACCOUNT,
    ("crm", "contact"): CONTACT,
    ("crm", "opportunity"): OPPORTUNITY,
    ("cpq", "product"): PRODUCT,
    ("cpq", "price_list"): PRICE_LIST,
    ("cpq", "price_list_item"): PRICE_LIST_ITEM,
    ("cpq", "quote"): QUOTE,
    ("cpq", "quote_line"): QUOTE_LINE,
    ("cpq", "quote_approval"): QUOTE_APPROVAL,
}


def bronze_schema(system: str, table: str) -> pa.Schema:
    """Return the full bronze schema (source columns plus metadata) for a table."""
    source = SOURCE_SCHEMAS[(system, table)]
    return pa.schema(list(source) + METADATA_FIELDS)
