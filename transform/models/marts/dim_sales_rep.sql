-- Grain: one row per sales rep, current state (SCD Type 1: changes overwrite).
WITH reps AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['systemuser_id']) }} AS sales_rep_sk,
        systemuser_id,
        full_name,
        email,
        job_title AS title,
        business_unit AS region,
        job_title = 'Sales Manager' AS is_manager,
        is_disabled
    FROM {{ ref('stg_crm__systemuser') }}
    WHERE is_latest
),

unknown_member AS (
    SELECT
        '-1' AS sales_rep_sk,
        '-1' AS systemuser_id,
        'Unknown' AS full_name,
        'Unknown' AS email,
        'Unknown' AS title,
        'Unknown' AS region,
        FALSE AS is_manager,
        FALSE AS is_disabled
)

SELECT
    sales_rep_sk,
    systemuser_id,
    full_name,
    email,
    title,
    region,
    is_manager,
    is_disabled
FROM reps
UNION ALL
SELECT
    sales_rep_sk,
    systemuser_id,
    full_name,
    email,
    title,
    region,
    is_manager,
    is_disabled
FROM unknown_member
