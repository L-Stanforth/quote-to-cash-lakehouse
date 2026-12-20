-- Business rule: an opportunity is in the same currency as its quotes' price list, which is
-- what lets me convert quote totals with the opportunity's exchange rate (ADR 0006).
SELECT
    quote_summary.quote_id,
    quote_summary.opportunity_id,
    quote_summary.currency_code AS quote_currency,
    current_opportunity.currency_code AS opportunity_currency
FROM {{ ref('int_quote__summary') }} AS quote_summary
INNER JOIN {{ ref('int_opportunity__current') }} AS current_opportunity
    ON quote_summary.opportunity_id = current_opportunity.opportunity_id
WHERE quote_summary.currency_code <> current_opportunity.currency_code
