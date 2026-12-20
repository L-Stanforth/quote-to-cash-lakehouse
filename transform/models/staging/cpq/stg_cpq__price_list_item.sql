-- CPQ column names are camelCase in bronze. I keep their real spelling here for readability.
-- Grain: one row per price_list_item version (key + modified_at), NOT current state.
-- Timestamps are ISO 8601 strings ending in Z, so they are already UTC.
-- Exact duplicates are dropped and casing is standardised here. Null foreign keys are left alone
-- on purpose, so the tests catch them rather than staging hiding them.
WITH source AS (
    SELECT *
    FROM {{ source('cpq', 'price_list_item') }}
    WHERE {{ as_of_filter() }}
    -- Exact duplicates share a key and a modified timestamp (parsed, to match is_latest). I keep the earliest load, which
    -- makes the choice deterministic.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY priceListItemId, {{ utc_from_iso('updatedAt') }}
        ORDER BY _loaded_at ASC, load_date ASC
    ) = 1
)

SELECT
    priceListItemId AS price_list_item_id,
    priceListId AS price_list_id,
    productId AS product_id,
    CAST(listPrice AS DECIMAL(18, 2)) AS list_price,
    {{ utc_from_iso('createdAt') }} AS created_at,
    {{ utc_from_iso('updatedAt') }} AS modified_at,
    _loaded_at,
    _batch_id,
    CAST(load_date AS DATE) AS load_date,
    -- Latest version by when it changed in the source, not when it landed in bronze. Late
    -- arriving rows are older versions that load after newer ones.
    ROW_NUMBER() OVER (
        PARTITION BY priceListItemId
        ORDER BY {{ utc_from_iso('updatedAt') }} DESC, _loaded_at DESC
    ) = 1 AS is_latest
FROM source
