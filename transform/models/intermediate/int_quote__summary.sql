-- Grain: one row per quote version (quote_id), at its latest status.
-- Rolls the lines and approvals up onto the quote and converts the total to GBP using the
-- parent opportunity's exchange rate. Quotes and opportunities always share a currency
-- (there's a test for it), so the opportunity's rate is the right one.
WITH quotes AS (
    SELECT
        quote_id,
        quote_number,
        version,
        opportunity_id,
        account_id,
        owner_id,
        price_list_id,
        status,
        quote_date,
        expiry_date,
        created_at,
        modified_at
    FROM {{ ref('stg_cpq__quote') }}
    WHERE is_latest
),

lines AS (
    SELECT
        quote_id,
        COUNT(*) AS line_count,
        SUM(quantity * list_price) AS total_list,
        SUM(net_price) AS total_net,
        MAX(discount_percent) AS max_discount_percent
    FROM {{ ref('stg_cpq__quote_line') }}
    WHERE is_latest
    GROUP BY quote_id
),

approvals AS (
    SELECT
        quote_id,
        COUNT(*) AS approval_count,
        BOOL_OR(decision = 'Approved') AS has_approved_approval,
        -- The most recently requested approval decides what the quote's approval state is.
        ARG_MAX(decision, requested_at) AS latest_approval_decision
    FROM {{ ref('stg_cpq__quote_approval') }}
    WHERE is_latest
    GROUP BY quote_id
),

opportunities AS (
    SELECT
        opportunity_id,
        exchange_rate
    FROM {{ ref('int_opportunity__current') }}
),

price_lists AS (
    SELECT
        price_list_id,
        currency_code
    FROM {{ ref('stg_cpq__price_list') }}
    WHERE is_latest
),

latest_versions AS (
    SELECT
        quote_number,
        MAX(version) AS latest_version
    FROM quotes
    GROUP BY quote_number
)

SELECT
    quotes.quote_id,
    quotes.quote_number,
    quotes.version,
    quotes.opportunity_id,
    quotes.account_id,
    quotes.owner_id,
    quotes.price_list_id,
    price_lists.currency_code,
    quotes.status,
    quotes.quote_date,
    quotes.expiry_date,
    quotes.created_at,
    quotes.modified_at,
    lines.total_list,
    lines.total_net,
    lines.max_discount_percent,
    approvals.latest_approval_decision,
    CAST(lines.total_net / opportunities.exchange_rate AS DECIMAL(19, 4)) AS total_net_gbp,
    -- Business rule: a line discount above 20% needs a manager's approval.
    COALESCE(lines.line_count, 0) AS line_count,
    COALESCE(lines.max_discount_percent > 20, FALSE) AS requires_approval,
    COALESCE(approvals.has_approved_approval, FALSE) AS has_approved_approval,
    quotes.version = latest_versions.latest_version AS is_latest_version
FROM quotes
INNER JOIN latest_versions
    ON quotes.quote_number = latest_versions.quote_number
LEFT JOIN lines
    ON quotes.quote_id = lines.quote_id
LEFT JOIN approvals
    ON quotes.quote_id = approvals.quote_id
LEFT JOIN opportunities
    ON quotes.opportunity_id = opportunities.opportunity_id
LEFT JOIN price_lists
    ON quotes.price_list_id = price_lists.price_list_id
