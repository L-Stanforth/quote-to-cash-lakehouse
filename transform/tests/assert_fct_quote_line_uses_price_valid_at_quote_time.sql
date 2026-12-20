-- Temporal join check: a quote line's list price (copied from the price list when the quote was
-- raised) must equal the list price of the dim_price version the fact joined to. It only passes
-- after a daily replay (ADR 0002): a single build of all the data has one version per item, so
-- older quotes would be matched to today's price.
SELECT
    fct_quote_line.quote_line_id,
    fct_quote_line.price_sk,
    fct_quote_line.list_price AS line_list_price,
    dim_price.list_price AS dim_list_price
FROM {{ ref('fct_quote_line') }} AS fct_quote_line
LEFT JOIN {{ ref('dim_price') }} AS dim_price
    ON fct_quote_line.price_sk = dim_price.price_sk
WHERE
    fct_quote_line.product_sk <> '-1'
    AND (
        fct_quote_line.price_sk = '-1'
        OR fct_quote_line.list_price <> dim_price.list_price
    )
