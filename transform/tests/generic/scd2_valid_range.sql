{#
    Every version must start before it ends. Returns the versions that don't.
#}
{% test scd2_valid_range(model, valid_from, valid_to) %}
SELECT
    {{ valid_from }} AS valid_from,
    {{ valid_to }} AS valid_to
FROM {{ model }}
WHERE {{ valid_from }} >= {{ valid_to }}
{% endtest %}
