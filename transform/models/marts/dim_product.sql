-- Grain: one row per product version (SCD Type 2). A rename or other change creates a new row.
-- Facts join to the version that was valid at the transaction time, via valid_from and valid_to.
WITH versions AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['product_id', 'valid_from']) }} AS product_sk,
        product_id,
        sku,
        product_name,
        product_family,
        unit_of_measure,
        is_active,
        valid_from,
        valid_to,
        valid_to = {{ far_future() }} AS is_current
    FROM {{ ref('snp_cpq__product') }}
),

-- Unknown member: facts point here when a product can't be found, instead of holding a NULL.
-- Its validity covers all time so it never falls out of a range join.
unknown_member AS (
    SELECT
        '-1' AS product_sk,
        '-1' AS product_id,
        'Unknown' AS sku,
        'Unknown' AS product_name,
        'Unknown' AS product_family,
        'Unknown' AS unit_of_measure,
        FALSE AS is_active,
        CAST('1900-01-01' AS TIMESTAMP) AS valid_from,
        {{ far_future() }} AS valid_to,
        TRUE AS is_current
)

SELECT
    product_sk,
    product_id,
    sku,
    product_name,
    product_family,
    unit_of_measure,
    is_active,
    valid_from,
    valid_to,
    is_current
FROM versions
UNION ALL
SELECT
    product_sk,
    product_id,
    sku,
    product_name,
    product_family,
    unit_of_measure,
    is_active,
    valid_from,
    valid_to,
    is_current
FROM unknown_member
