-- Grain: one row per opportunity version (key + modified_at), NOT current state.
-- Money stays in the transaction currency (ADR 0006). stepname is split into a name and a number.
-- Exact duplicates are dropped and casing is standardised here. Null foreign keys are left alone
-- on purpose, so the tests catch them rather than staging hiding them.
WITH source AS (
    SELECT *
    FROM {{ source('crm', 'opportunity') }}
    WHERE {{ as_of_filter() }}
    -- Exact duplicates share a key and a modified timestamp. I keep the earliest load, which
    -- makes the choice deterministic.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY opportunityid, modifiedon
        ORDER BY _loaded_at ASC, load_date ASC
    ) = 1
)

SELECT
    opportunityid AS opportunity_id,
    name AS opportunity_name,
    customerid AS account_id,
    parentcontactid AS contact_id,
    ownerid AS owner_id,
    {{ canonical("SPLIT_PART(stepname, '-', 2)", ['Qualify', 'Develop', 'Propose', 'Close']) }} AS stage_name,
    TRY_CAST(SPLIT_PART(stepname, '-', 1) AS INTEGER) AS stage_number,
    statecode AS state_code,
    CASE statecode
        WHEN 0 THEN 'Open'
        WHEN 1 THEN 'Won'
        WHEN 2 THEN 'Lost'
        -- Keep an unrecognised code visible so the tests fail, rather than hiding it as NULL.
        ELSE 'Unknown (' || CAST(statecode AS VARCHAR) || ')'
    END AS status,
    UPPER(TRIM(transactioncurrencyid)) AS currency_code,
    exchangerate AS exchange_rate,
    estimatedvalue AS estimated_value,
    estimatedclosedate AS estimated_close_date,
    actualvalue AS actual_value,
    actualclosedate AS actual_close_date,
    {{ utc_from_tz('createdon') }} AS created_at,
    {{ utc_from_tz('modifiedon') }} AS modified_at,
    _loaded_at,
    _batch_id,
    CAST(load_date AS DATE) AS load_date,
    -- Latest version by when it changed in the source, not when it landed in bronze. Late
    -- arriving rows are older versions that load after newer ones.
    ROW_NUMBER() OVER (
        PARTITION BY opportunityid
        ORDER BY {{ utc_from_tz('modifiedon') }} DESC, _loaded_at DESC
    ) = 1 AS is_latest
FROM source
