-- Fichiers par origine et par destination : quatre niveaux par zone, empilés avec leur niveau.
{% set niveaux = [('total', 'region_total', none), ('type', 'region_type', 'type_code'),
                  ('groupe', 'region_groupe_nst', 'groupe_code'), ('nst', 'region_nst', 'nst_code')] %}
{% for niveau, table, col in niveaux %}
select
    '{{ niveau }}'::text                                                 as niveau_agregation,
    annee::smallint                                                      as annee,
    sens,
    zone_code,
    {{ 'type_code' if col == 'type_code' else 'null::text' }}            as type_code,
    {{ 'groupe_code' if col == 'groupe_code' else 'null::text' }}        as groupe_code,
    {{ 'nst_code' if col == 'nst_code' else 'null::text' }}              as nst_code,
    {{ mesure('tonnes') }},
    {{ mesure('tkm') }},
    "_source_row"::integer                                               as source_ligne
from {{ source('staging', table) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
