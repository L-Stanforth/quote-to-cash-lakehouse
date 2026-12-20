{#
    By default dbt builds "<target schema>_<custom schema>" (so main_staging). I want the
    layers to be plain `staging` and `intermediate` schemas in the warehouse, so I use the
    custom schema name as it is.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
