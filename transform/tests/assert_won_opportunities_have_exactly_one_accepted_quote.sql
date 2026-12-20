-- Business rule: a won opportunity has exactly one Accepted quote, and an open or lost one
-- has none. Returns every opportunity that breaks that.
WITH accepted AS (
    SELECT
        opportunity_id,
        COUNT(*) AS accepted_quote_count
    FROM {{ ref('int_quote__summary') }}
    WHERE status = 'Accepted'
    GROUP BY opportunity_id
)

SELECT
    opportunities.opportunity_id,
    opportunities.status,
    COALESCE(accepted.accepted_quote_count, 0) AS accepted_quote_count
FROM {{ ref('int_opportunity__current') }} AS opportunities
LEFT JOIN accepted
    ON opportunities.opportunity_id = accepted.opportunity_id
WHERE COALESCE(accepted.accepted_quote_count, 0) <> CASE WHEN opportunities.status = 'Won' THEN 1 ELSE 0 END
