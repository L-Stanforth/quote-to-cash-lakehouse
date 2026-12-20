-- Business rule: net = quantity x list price x (1 - discount / 100). Returns the lines that
-- are out by more than a penny (the source rounds net to 2 decimal places).
SELECT
    quote_line_id,
    quantity,
    list_price,
    discount_percent,
    net_price,
    quantity * list_price * (1 - discount_percent / 100) AS expected_net_price
FROM {{ ref('stg_cpq__quote_line') }}
WHERE
    is_latest
    AND ABS(net_price - quantity * list_price * (1 - discount_percent / 100)) > 0.01
