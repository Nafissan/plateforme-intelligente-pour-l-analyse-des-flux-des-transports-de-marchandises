{#- Schéma = nom configuré (dwh, marts) + suffixe de l'exécution ("__next" dans le pipeline).
    dbt construit ainsi un nouvel entrepôt à côté de l'ancien ; le pipeline les échange ensuite. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set base = custom_schema_name if custom_schema_name is not none else target.schema -%}
    {{ base ~ var('schema_suffix', '') }}
{%- endmacro %}
