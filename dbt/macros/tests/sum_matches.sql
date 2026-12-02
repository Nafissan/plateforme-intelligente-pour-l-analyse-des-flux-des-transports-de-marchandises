{#- Contrôle d'additivité : la somme de `measure` par groupe = la valeur de `compare_measure` dans
    `compare_model`. Seuls les groupes entièrement connus sont comparés : une cellule secrète compte pour 0
    si son groupe contient une ligne d'agrégat confidentiel (qui contient sa valeur) ; toute autre valeur
    inconnue écarte le groupe. Échec : les groupes dont l'écart relatif dépasse la tolérance. -#}
{% test sum_matches(model, measure, group_by, compare_model, compare_measure, compare_group_by=none,
                    where='true', compare_where='true', quality_column=none, tolerance=none) %}
{%- set cg = compare_group_by or group_by -%}
{%- set tol = tolerance if tolerance is not none else var('tolerance') -%}
{%- set q = quality_column or "'observee'" -%}
with parts as (
    select {{ group_by | join(', ') }},
           sum({{ measure }})                                                    as somme,
           bool_or({{ measure }} is null and {{ q }} <> 'confidentielle')        as inconnu,
           bool_or({{ q }} = 'confidentielle')                                   as a_secret,
           bool_or({{ q }} = 'agregat_confidentiel')                             as a_agregat
    from {{ model }}
    where {{ where }}
    group by {{ group_by | join(', ') }}
),
totaux as (
    select {% for c in cg %}{{ c }} as {{ group_by[loop.index0] }}, {% endfor %}{{ compare_measure }} as total
    from {{ compare_model }}
    where {{ compare_where }}
)
select p.*, t.total, abs(p.somme - t.total) / t.total as ecart_relatif
from parts p
join totaux t using ({{ group_by | join(', ') }})
where not p.inconnu
  and (not p.a_secret or p.a_agregat)
  and t.total > 0
  and abs(p.somme - t.total) / t.total > {{ tol }}
{% endtest %}
