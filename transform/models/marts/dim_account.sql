-- Grain: one row per account, current state (SCD Type 1: changes overwrite).
WITH accounts AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['account_id']) }} AS account_sk,
        account_id,
        account_name,
        industry,
        city,
        country,
        owner_id,
        status
    FROM {{ ref('stg_crm__account') }}
    WHERE is_latest
),

unknown_member AS (
    SELECT
        '-1' AS account_sk,
        '-1' AS account_id,
        'Unknown' AS account_name,
        'Unknown' AS industry,
        'Unknown' AS city,
        'Unknown' AS country,
        '-1' AS owner_id,
        'Unknown' AS status
)

SELECT
    account_sk,
    account_id,
    account_name,
    industry,
    city,
    country,
    owner_id,
    status
FROM accounts
UNION ALL
SELECT
    account_sk,
    account_id,
    account_name,
    industry,
    city,
    country,
    owner_id,
    status
FROM unknown_member
