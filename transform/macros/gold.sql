{# Helpers shared by the gold models. #}

{#
    Smart date key in YYYYMMDD form, the usual Kimball convention for joining to dim_date.
    A missing date becomes -1, the unknown member, so facts never carry a NULL key.
#}
{% macro date_key(column) -%}
    COALESCE(CAST(STRFTIME({{ column }}, '%Y%m%d') AS INTEGER), -1)
{%- endmacro %}

{#
    The "no end date" value for the current version of a type 2 row. One place, so the
    dimensions and the unknown members can't drift apart. The snapshot YAML can't call it if
    dbt doesn't render macros there, in which case it carries a matching literal and a comment.
#}
{% macro far_future() -%}
    CAST('9999-12-31' AS TIMESTAMP)
{%- endmacro %}
