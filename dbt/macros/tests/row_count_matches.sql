{#- Contrôle de volume : autant de lignes dans le modèle (filtré) que dans la table de comparaison
    (filtrée). Détecte une ligne perdue ou dupliquée par une jointure entre le staging et l'entrepôt. -#}
{% test row_count_matches(model, compare_model, where='true', compare_where='true') %}
with a as (select count(*) as n from {{ model }} where {{ where }}),
     b as (select count(*) as n from {{ compare_model }} where {{ compare_where }})
select a.n as lignes_modele, b.n as lignes_attendues
from a cross join b
where a.n <> b.n
{% endtest %}
