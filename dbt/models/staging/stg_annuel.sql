-- Fichier annuel : les six niveaux d'agrégation publiés, empilés avec leur niveau.
{% set niveaux = [
    ('total_annuel',                false, false, false, false, true),
    ('annuel_par_type',             true,  false, false, false, true),
    ('mensuel_par_type',            true,  true,  false, false, true),
    ('annuel_par_marchandise',      false, false, true,  false, false),
    ('annuel_type_marchandise',     true,  false, true,  false, false),
    ('annuel_matieres_dangereuses', false, false, false, true,  false),
] %}
{% for nom, a_type, a_mois, a_nst, a_rid, a_trains in niveaux %}
select
    '{{ nom }}'::text                                               as niveau_agregation,
    annee::smallint                                                 as annee,
    {{ 'mois::smallint' if a_mois else 'null::smallint' }}          as mois,
    {{ 'type_code' if a_type else 'null::text' }}                   as type_code,
    {{ 'nst_2_code' if a_nst else 'null::text' }}                   as nst_code,
    {{ 'rid_code' if a_rid else 'null::text' }}                     as rid_code,
    {{ mesure('tonnes') }},
    {{ mesure('tkm') }},
    {{ mesure('trainskm', present=a_trains) }},
    "_source_row"::integer                                          as source_ligne
from {{ source('staging', nom) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
