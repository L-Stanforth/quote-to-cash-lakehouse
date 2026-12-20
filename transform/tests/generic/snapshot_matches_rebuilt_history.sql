{#
    Reconciliation (ADR 0002, option 2): rebuild a table's history straight from the staging
    versions and compare it with the snapshot. The snapshot only sees end-of-day state, so the
    rebuild keeps the last version of each key per load day. Returns rows that are in one but
    not the other. Only meaningful after a daily replay: one build of all the data has just one
    version per key.
#}
{% test snapshot_matches_rebuilt_history(model, staging_model, key, compare_columns) %}
{%- set columns = compare_columns | join(', ') -%}
WITH rebuilt AS (
    SELECT
        {{ key }},
        modified_at AS valid_from,
        {{ columns }}
    FROM {{ staging_model }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY {{ key }}, load_date
        ORDER BY modified_at DESC, _loaded_at DESC
    ) = 1
),

snapshot AS (
    SELECT
        {{ key }},
        valid_from,
        {{ columns }}
    FROM {{ model }}
),

missing_from_snapshot AS (
    SELECT
        'missing from snapshot' AS problem,
        {{ key }},
        valid_from
    FROM (
        SELECT
            {{ key }},
            valid_from,
            {{ columns }}
        FROM rebuilt
        EXCEPT
        SELECT
            {{ key }},
            valid_from,
            {{ columns }}
        FROM snapshot
    ) AS diff
),

unexpected_in_snapshot AS (
    SELECT
        'unexpected in snapshot' AS problem,
        {{ key }},
        valid_from
    FROM (
        SELECT
            {{ key }},
            valid_from,
            {{ columns }}
        FROM snapshot
        EXCEPT
        SELECT
            {{ key }},
            valid_from,
            {{ columns }}
        FROM rebuilt
    ) AS diff
)

SELECT
    problem,
    {{ key }},
    valid_from
FROM missing_from_snapshot
UNION ALL
SELECT
    problem,
    {{ key }},
    valid_from
FROM unexpected_in_snapshot
{% endtest %}
