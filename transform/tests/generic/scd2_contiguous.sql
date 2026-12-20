{#
    Versions of one natural key must not overlap and must leave no gaps: each version's valid_to
    equals the next version's valid_from. Returns the versions that break that.
#}
{% test scd2_contiguous(model, natural_key, valid_from, valid_to) %}
WITH ordered AS (
    SELECT
        {{ natural_key }} AS natural_key,
        {{ valid_from }} AS valid_from,
        {{ valid_to }} AS valid_to,
        LEAD({{ valid_from }}) OVER (
            PARTITION BY {{ natural_key }}
            ORDER BY {{ valid_from }} ASC
        ) AS next_valid_from
    FROM {{ model }}
)

SELECT
    natural_key,
    valid_from,
    valid_to,
    next_valid_from
FROM ordered
WHERE next_valid_from IS NOT NULL
    AND next_valid_from <> valid_to
{% endtest %}
