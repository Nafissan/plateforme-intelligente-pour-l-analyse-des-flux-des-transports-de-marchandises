{#- Contrôle de volume : aucune année manquante entre la première et la dernière (par groupe si demandé). -#}
{% test years_contiguous(model, column_name='annee', group_by=none, where='true') %}
{%- set g = group_by or [] -%}
with annees as (
    select distinct {% for c in g %}{{ c }}, {% endfor %}{{ column_name }} as annee
    from {{ model }} where {{ where }}
),
suivantes as (
    select *, lead(annee) over ({% if g %}partition by {{ g | join(', ') }} {% endif %}order by annee) as suivante
    from annees
)
select * from suivantes where suivante is not null and suivante <> annee + 1
{% endtest %}
