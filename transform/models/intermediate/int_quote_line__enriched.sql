-- Grain: one row per quote line. Lines are immutable per quote version, so a line belongs to
-- exactly one quote version.
-- Joins the quote version's attributes onto each line and converts the net price to GBP using
-- the parent opportunity's exchange rate (ADR 0006). This feeds fct_quote_line.
WITH lines AS (
    SELECT
        quote_line_id,
        quote_id,
        line_number,
        product_id,
        quantity,
        list_price,
        discount_percent,
        net_price,
        created_at,
        modified_at
    FROM {{ ref('stg_cpq__quote_line') }}
    WHERE is_latest
),

quotes AS (
    SELECT
        quote_id,
        quote_number,
        version,
        status,
        quote_date,
        opportunity_id,
        account_id,
        owner_id,
        price_list_id,
        currency_code
    FROM {{ ref('int_quote__summary') }}
),

opportunities AS (
    SELECT
        opportunity_id,
        exchange_rate
    FROM {{ ref('int_opportunity__current') }}
)

SELECT
    lines.quote_line_id,
    lines.quote_id,
    quotes.quote_number,
    quotes.version,
    quotes.status AS quote_status,
    quotes.quote_date,
    quotes.opportunity_id,
    quotes.account_id,
    quotes.owner_id,
    quotes.price_list_id,
    quotes.currency_code,
    lines.line_number,
    lines.product_id,
    lines.quantity,
    lines.list_price,
    lines.discount_percent,
    lines.net_price,
    CAST(lines.net_price / opportunities.exchange_rate AS DECIMAL(19, 4)) AS net_price_gbp,
    lines.created_at,
    lines.modified_at
FROM lines
LEFT JOIN quotes
    ON lines.quote_id = quotes.quote_id
LEFT JOIN opportunities
    ON quotes.opportunity_id = opportunities.opportunity_id
