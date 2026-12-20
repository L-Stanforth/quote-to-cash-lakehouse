-- Grain: one row per opportunity, current state.
-- Quote measures roll up every quote version on the deal. quote_cycle_days is the time from the
-- first quote being created to the accepted quote, for the dashboard's quote cycle time.
WITH opportunities AS (
    SELECT
        opportunity_id,
        account_id,
        owner_id,
        status,
        stage_name,
        currency_code,
        estimated_value,
        estimated_value_gbp,
        actual_value,
        actual_value_gbp,
        cycle_days,
        days_open,
        created_at,
        actual_close_date
    FROM {{ ref('int_opportunity__current') }}
),

quote_rollup AS (
    SELECT
        opportunity_id,
        COUNT(DISTINCT quote_number) AS quote_count,
        MAX(version) AS max_quote_version,
        MIN(created_at) AS first_quote_at
    FROM {{ ref('int_quote__summary') }}
    GROUP BY opportunity_id
),

-- A won deal has exactly one Accepted quote version (there's a test for it). If that ever broke,
-- I still want a deterministic pick: the first one accepted, with quote_id as the tie-breaker.
accepted_quote AS (
    SELECT
        opportunity_id,
        quote_id,
        modified_at
    FROM {{ ref('int_quote__summary') }}
    WHERE status = 'Accepted'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY opportunity_id
        ORDER BY modified_at ASC, quote_id ASC
    ) = 1
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['opportunities.opportunity_id']) }} AS opportunity_sk,
    COALESCE(dim_account.account_sk, '-1') AS account_sk,
    COALESCE(dim_sales_rep.sales_rep_sk, '-1') AS sales_rep_sk,
    {{ date_key('opportunities.created_at') }} AS created_date_key,
    {{ date_key('opportunities.actual_close_date') }} AS close_date_key,
    opportunities.opportunity_id,
    opportunities.status,
    opportunities.stage_name,
    opportunities.currency_code AS currency,
    opportunities.estimated_value,
    opportunities.estimated_value_gbp,
    opportunities.actual_value,
    opportunities.actual_value_gbp,
    opportunities.cycle_days,
    opportunities.days_open,
    COALESCE(quote_rollup.quote_count, 0) AS quote_count,
    quote_rollup.max_quote_version,
    accepted_quote.quote_id AS accepted_quote_id,
    quote_rollup.first_quote_at,
    accepted_quote.modified_at AS accepted_quote_at,
    DATE_DIFF('day', quote_rollup.first_quote_at, accepted_quote.modified_at) AS quote_cycle_days
FROM opportunities
LEFT JOIN quote_rollup
    ON opportunities.opportunity_id = quote_rollup.opportunity_id
LEFT JOIN accepted_quote
    ON opportunities.opportunity_id = accepted_quote.opportunity_id
LEFT JOIN {{ ref('dim_account') }} AS dim_account
    ON opportunities.account_id = dim_account.account_id
LEFT JOIN {{ ref('dim_sales_rep') }} AS dim_sales_rep
    ON opportunities.owner_id = dim_sales_rep.systemuser_id
