-- Grain: one row per quote line. Lines are immutable and belong to exactly one quote version,
-- so this is one row per quote line version.
-- The product and price keys point at the dimension version that was valid when the line was
-- created (valid_from <= created_at < valid_to), not the current one. That temporal join is
-- the whole point of the SCD2 dimensions.
WITH lines AS (
    SELECT
        quote_line_id,
        quote_id,
        quote_number,
        version,
        quote_status,
        quote_date,
        opportunity_id,
        account_id,
        owner_id,
        price_list_id,
        currency_code,
        product_id,
        quantity,
        list_price,
        discount_percent,
        net_price,
        net_price_gbp,
        created_at
    FROM {{ ref('int_quote_line__enriched') }}
),

quotes AS (
    SELECT
        quote_id,
        is_latest_version,
        requires_approval
    FROM {{ ref('int_quote__summary') }}
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['lines.quote_line_id']) }} AS quote_line_sk,
    COALESCE(dim_product.product_sk, '-1') AS product_sk,
    COALESCE(dim_price.price_sk, '-1') AS price_sk,
    COALESCE(dim_account.account_sk, '-1') AS account_sk,
    COALESCE(dim_sales_rep.sales_rep_sk, '-1') AS sales_rep_sk,
    {{ date_key('lines.quote_date') }} AS quote_date_key,
    lines.quote_line_id,
    lines.quote_id,
    lines.quote_number,
    lines.version AS quote_version,
    lines.opportunity_id,
    lines.quote_status,
    quotes.is_latest_version,
    lines.currency_code AS currency,
    lines.quantity,
    lines.list_price,
    lines.discount_percent,
    lines.net_price,
    lines.net_price_gbp,
    lines.quantity * lines.list_price AS list_amount,
    lines.quantity * lines.list_price - lines.net_price AS discount_amount,
    quotes.requires_approval
FROM lines
LEFT JOIN quotes
    ON lines.quote_id = quotes.quote_id
LEFT JOIN {{ ref('dim_product') }} AS dim_product
    ON
        lines.product_id = dim_product.product_id
        AND lines.created_at >= dim_product.valid_from
        AND lines.created_at < dim_product.valid_to
LEFT JOIN {{ ref('dim_price') }} AS dim_price
    ON
        lines.price_list_id = dim_price.price_list_id
        AND lines.product_id = dim_price.product_id
        AND lines.created_at >= dim_price.valid_from
        AND lines.created_at < dim_price.valid_to
LEFT JOIN {{ ref('dim_account') }} AS dim_account
    ON lines.account_id = dim_account.account_id
LEFT JOIN {{ ref('dim_sales_rep') }} AS dim_sales_rep
    ON lines.owner_id = dim_sales_rep.systemuser_id
