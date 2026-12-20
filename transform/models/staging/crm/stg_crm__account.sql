-- Grain: one row per account version (key + modified_at), NOT current state.
-- Timestamps are converted from tz-aware to UTC without a zone.
-- Exact duplicates are dropped and casing is standardised here. Null foreign keys are left alone
-- on purpose, so the tests catch them rather than staging hiding them.
WITH source AS (
    SELECT *
    FROM {{ source('crm', 'account') }}
    WHERE {{ as_of_filter() }}
    -- Exact duplicates share a key and a modified timestamp. I keep the earliest load, which
    -- makes the choice deterministic.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY accountid, modifiedon
        ORDER BY _loaded_at ASC, load_date ASC
    ) = 1
)

SELECT
    accountid AS account_id,
    name AS account_name,
    accountnumber AS account_number,
    industrycode AS industry,
    address1_city AS city,
    {{ canonical('address1_country', ['United Kingdom', 'Ireland', 'Germany', 'France', 'Netherlands', 'United States']) }} AS country,
    ownerid AS owner_id,
    statecode AS state_code,
    CASE statecode
        WHEN 0 THEN 'Active'
        WHEN 1 THEN 'Inactive'
        -- Keep an unrecognised code visible so the tests fail, rather than hiding it as NULL.
        ELSE 'Unknown (' || CAST(statecode AS VARCHAR) || ')'
    END AS status,
    {{ utc_from_tz('createdon') }} AS created_at,
    {{ utc_from_tz('modifiedon') }} AS modified_at,
    _loaded_at,
    _batch_id,
    CAST(load_date AS DATE) AS load_date,
    -- Latest version by when it changed in the source, not when it landed in bronze. Late
    -- arriving rows are older versions that load after newer ones.
    ROW_NUMBER() OVER (
        PARTITION BY accountid
        ORDER BY {{ utc_from_tz('modifiedon') }} DESC, _loaded_at DESC
    ) = 1 AS is_latest
FROM source
