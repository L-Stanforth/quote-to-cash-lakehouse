-- Grain: one row per opportunity (current state, i.e. the latest version).
-- Open deals are aged against the data horizon (int_data__horizon), not the wall clock.
-- Values are converted to GBP with the exchange rate captured on the deal (ADR 0006), so
-- historical deals don't move when rates do.
WITH latest AS (
    SELECT
        opportunity_id,
        opportunity_name,
        account_id,
        contact_id,
        owner_id,
        stage_name,
        stage_number,
        state_code,
        status,
        currency_code,
        exchange_rate,
        estimated_value,
        estimated_close_date,
        actual_value,
        actual_close_date,
        created_at,
        modified_at
    FROM {{ ref('stg_crm__opportunity') }}
    WHERE is_latest
)

SELECT
    latest.opportunity_id,
    latest.opportunity_name,
    latest.account_id,
    latest.contact_id,
    latest.owner_id,
    latest.stage_name,
    latest.stage_number,
    latest.state_code,
    latest.status,
    latest.currency_code,
    latest.exchange_rate,
    latest.estimated_value,
    CAST(latest.estimated_value / latest.exchange_rate AS DECIMAL(19, 4)) AS estimated_value_gbp,
    latest.actual_value,
    CAST(latest.actual_value / latest.exchange_rate AS DECIMAL(19, 4)) AS actual_value_gbp,
    latest.estimated_close_date,
    latest.actual_close_date,
    latest.created_at,
    latest.modified_at,
    -- Open deals: how long they have been open. Closed deals: created to closed.
    CASE
        WHEN latest.status = 'Open'
            THEN DATE_DIFF('day', CAST(latest.created_at AS DATE), data_horizon.data_as_of_date)
    END AS days_open,
    CASE
        WHEN latest.status IN ('Won', 'Lost')
            THEN DATE_DIFF('day', CAST(latest.created_at AS DATE), latest.actual_close_date)
    END AS cycle_days
FROM latest
CROSS JOIN {{ ref('int_data__horizon') }} AS data_horizon
