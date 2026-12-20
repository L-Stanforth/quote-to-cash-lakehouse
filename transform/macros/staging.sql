{# Small helpers shared by the staging models, so each model only says what is different. #}

{#
    Bronze is read up to the as_of_date variable only (ADR 0002). load_date comes from the
    hive partition folder, so I cast it in case it arrives as text.
#}
{% macro as_of_filter() -%}
    CAST(load_date AS DATE) <= CAST('{{ var("as_of_date") }}' AS DATE)
{%- endmacro %}

{# CRM timestamps are timezone-aware. I convert to UTC and drop the zone. #}
{% macro utc_from_tz(column) -%}
    CAST({{ column }} AT TIME ZONE 'UTC' AS TIMESTAMP)
{%- endmacro %}

{# CPQ timestamps are ISO 8601 strings ending in Z, so they are already UTC. #}
{% macro utc_from_iso(column) -%}
    CAST(CAST({{ column }} AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS TIMESTAMP)
{%- endmacro %}

{#
    Maps any casing of a known value back to its canonical spelling. Values I don't
    recognise pass through unchanged, so the accepted_values tests still catch them
    rather than staging quietly hiding them.
#}
{% macro canonical(column, values) -%}
    CASE LOWER(TRIM({{ column }}))
        {%- for value in values %}
        WHEN '{{ value | lower }}' THEN '{{ value }}'
        {%- endfor %}
        ELSE {{ column }}
    END
{%- endmacro %}
