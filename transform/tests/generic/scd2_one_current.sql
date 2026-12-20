{#
    Every natural key has exactly one current version. Returns the keys with none or several.
#}
{% test scd2_one_current(model, natural_key, is_current) %}
SELECT
    {{ natural_key }} AS natural_key,
    SUM(CASE WHEN {{ is_current }} THEN 1 ELSE 0 END) AS current_versions
FROM {{ model }}
GROUP BY {{ natural_key }}
HAVING SUM(CASE WHEN {{ is_current }} THEN 1 ELSE 0 END) <> 1
{% endtest %}
