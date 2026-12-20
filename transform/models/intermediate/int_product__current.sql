{{ config(materialized='view') }}

-- Grain: one row per product (latest version as of as_of_date).
-- This is what the product snapshot reads each day. The snapshot compares it with the history
-- it already holds, so it only ever needs the latest version (ADR 0002).
SELECT
    product_id,
    sku,
    product_name,
    product_family,
    unit_of_measure,
    is_active,
    created_at,
    modified_at
FROM {{ ref('stg_cpq__product') }}
WHERE is_latest
