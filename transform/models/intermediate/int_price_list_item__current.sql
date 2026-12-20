{{ config(materialized='view') }}

-- Grain: one row per price list item (latest version as of as_of_date).
-- This is what the price snapshot reads each day (ADR 0002).
SELECT
    price_list_item_id,
    price_list_id,
    product_id,
    list_price,
    created_at,
    modified_at
FROM {{ ref('stg_cpq__price_list_item') }}
WHERE is_latest
