-- Business rule: no opportunity, whatever its status, has more than one Accepted quote version.
-- Returns the opportunities that do.
SELECT
    opportunity_id,
    COUNT(*) AS accepted_quote_count
FROM {{ ref('int_quote__summary') }}
WHERE status = 'Accepted'
GROUP BY opportunity_id
HAVING COUNT(*) > 1
