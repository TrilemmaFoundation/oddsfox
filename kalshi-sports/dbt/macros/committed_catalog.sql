{% macro committed_catalog() -%}
    work_key = coalesce((select value from {{ source('ops', 'state') }} where key = 'catalog_run'), '')
{%- endmacro %}
