-- Grain: one row per price list item version (SCD Type 2). A price change creates a new row.
-- previous_list_price and price_change_pct let the dashboard measure the impact of a repricing.
WITH versions AS (
    SELECT
        price_list_item_id,
        price_list_id,
        product_id,
        list_price,
        valid_from,
        valid_to,
        LAG(list_price) OVER (
            PARTITION BY price_list_item_id
            ORDER BY valid_from ASC
        ) AS previous_list_price
    FROM {{ ref('snp_cpq__price_list_item') }}
),

price_lists AS (
    SELECT
        price_list_id,
        price_list_name,
        currency_code
    FROM {{ ref('stg_cpq__price_list') }}
    WHERE is_latest
),

priced AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['versions.price_list_item_id', 'versions.valid_from']) }}
            AS price_sk,
        versions.price_list_item_id,
        versions.price_list_id,
        COALESCE(price_lists.price_list_name, 'Unknown') AS price_list_name,
        COALESCE(price_lists.currency_code, 'Unknown') AS currency,
        versions.product_id,
        versions.list_price,
        versions.previous_list_price,
        -- NULL for the first version of an item, since there is nothing to compare with.
        CAST(
            (versions.list_price - versions.previous_list_price) / versions.previous_list_price * 100
            AS DECIMAL(9, 2)
        ) AS price_change_pct,
        versions.valid_from,
        versions.valid_to,
        versions.valid_to = {{ far_future() }} AS is_current
    FROM versions
    LEFT JOIN price_lists
        ON versions.price_list_id = price_lists.price_list_id
),

unknown_member AS (
    SELECT
        '-1' AS price_sk,
        '-1' AS price_list_item_id,
        '-1' AS price_list_id,
        'Unknown' AS price_list_name,
        'Unknown' AS currency,
        '-1' AS product_id,
        CAST(NULL AS DECIMAL(18, 2)) AS list_price,
        CAST(NULL AS DECIMAL(18, 2)) AS previous_list_price,
        CAST(NULL AS DECIMAL(9, 2)) AS price_change_pct,
        CAST('1900-01-01' AS TIMESTAMP) AS valid_from,
        {{ far_future() }} AS valid_to,
        TRUE AS is_current
)

SELECT
    price_sk,
    price_list_item_id,
    price_list_id,
    price_list_name,
    currency,
    product_id,
    list_price,
    previous_list_price,
    price_change_pct,
    valid_from,
    valid_to,
    is_current
FROM priced
UNION ALL
SELECT
    price_sk,
    price_list_item_id,
    price_list_id,
    price_list_name,
    currency,
    product_id,
    list_price,
    previous_list_price,
    price_change_pct,
    valid_from,
    valid_to,
    is_current
FROM unknown_member
