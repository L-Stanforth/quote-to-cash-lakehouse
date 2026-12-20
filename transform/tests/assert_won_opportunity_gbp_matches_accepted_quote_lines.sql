-- GBP reconciliation: for a won deal, the actual value in GBP on fct_opportunity must equal the
-- sum of the GBP net price over the lines of its Accepted quote in fct_quote_line (within a penny).
-- Returns the won deals where the two disagree.
WITH accepted_lines AS (
    SELECT
        opportunity_id,
        SUM(net_price_gbp) AS lines_net_gbp
    FROM {{ ref('fct_quote_line') }}
    WHERE quote_status = 'Accepted'
    GROUP BY opportunity_id
)

SELECT
    fct_opportunity.opportunity_id,
    fct_opportunity.actual_value_gbp,
    accepted_lines.lines_net_gbp
FROM {{ ref('fct_opportunity') }} AS fct_opportunity
LEFT JOIN accepted_lines
    ON fct_opportunity.opportunity_id = accepted_lines.opportunity_id
WHERE
    fct_opportunity.status = 'Won'
    AND (
        accepted_lines.lines_net_gbp IS NULL
        OR ABS(fct_opportunity.actual_value_gbp - accepted_lines.lines_net_gbp) > 0.01
    )
