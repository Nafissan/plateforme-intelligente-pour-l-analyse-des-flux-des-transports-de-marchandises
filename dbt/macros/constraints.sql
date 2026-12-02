{#- Contraintes PostgreSQL ajoutées après la construction d'une table (post-hook).
    dbt ne les crée pas lui-même ; elles documentent le modèle et protègent les jointures. -#}
{% macro primary_key(columns) -%}
    alter table {{ this }} add primary key ({{ columns | join(', ') }})
{%- endmacro %}

{% macro foreign_key(column, model, ref_column) -%}
    alter table {{ this }} add foreign key ({{ column }}) references {{ ref(model) }} ({{ ref_column }})
{%- endmacro %}

{% macro unique_key(columns) -%}
    alter table {{ this }} add unique ({{ columns | join(', ') }})
{%- endmacro %}
