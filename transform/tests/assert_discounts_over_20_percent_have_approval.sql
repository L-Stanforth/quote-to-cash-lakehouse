-- Business rule: a quote that is Approved or Accepted and has a line discount above 20% must
-- have an Approved approval. Returns the quotes that don't.
SELECT
    quote_id,
    quote_number,
    status,
    max_discount_percent,
    latest_approval_decision
FROM {{ ref('int_quote__summary') }}
WHERE
    status IN ('Approved', 'Accepted')
    AND requires_approval
    AND NOT has_approved_approval
