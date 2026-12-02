{{ config(
    post_hook=[
        "{{ primary_key(['fait_id']) }}",
        "{{ unique_key(['temps_id', 'sens', 'zone_code', 'flux_code', 'groupe_code', 'nst_code']) }}",
        "{{ foreign_key('temps_id', 'dim_temps', 'temps_id') }}",
        "{{ foreign_key('zone_code', 'dim_zone', 'zone_code') }}",
        "{{ foreign_key('flux_code', 'dim_flux', 'flux_code') }}",
        "{{ foreign_key('groupe_code', 'dim_groupe_marchandise', 'groupe_code') }}",
        "{{ foreign_key('nst_code', 'dim_marchandise', 'nst_code') }}",
        "{{ foreign_key('source_id', 'dim_source', 'source_id') }}",
        "{{ foreign_key('tonnes_qualite', 'dim_qualite', 'qualite') }}",
        "{{ foreign_key('tkm_qualite', 'dim_qualite', 'qualite') }}"
    ],
    indexes=[{'columns': ['niveau_agregation', 'sens', 'temps_id']}, {'columns': ['zone_code']}, {'columns': ['nst_code']}]) }}
-- depends_on: {{ ref('dim_temps') }} {{ ref('dim_zone') }} {{ ref('dim_flux') }} {{ ref('dim_groupe_marchandise') }}
-- depends_on: {{ ref('dim_marchandise') }} {{ ref('dim_source') }} {{ ref('dim_qualite') }}
select
    row_number() over (order by niveau_agregation, sens, annee, zone_code, type_code nulls first,
                       groupe_code nulls first, nst_code nulls first)::bigint as fait_id,
    niveau_agregation,
    (annee * 100)::integer                                         as temps_id,
    sens,
    zone_code,
    coalesce(type_code, 'TOUS')                                    as flux_code,
    coalesce(groupe_code, 'TOUS')                                  as groupe_code,
    coalesce(nst_code, 'TOUS')                                     as nst_code,
    case sens when 'origine' then 'rail_origine' else 'rail_destination' end as source_id,
    tonnes, tonnes_publie, tonnes_qualite,
    tkm, tkm_publie, tkm_qualite,
    source_ligne
from {{ ref('stg_region') }}
