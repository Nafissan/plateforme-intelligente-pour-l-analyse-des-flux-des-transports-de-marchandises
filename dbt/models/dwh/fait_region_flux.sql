{{ config(
    post_hook=[
        "{{ primary_key(['fait_id']) }}",
        "{{ unique_key(['temps_id', 'zone_code', 'type_flux_code', 'nst_code']) }}",
        "{{ foreign_key('temps_id', 'dim_temps', 'temps_id') }}",
        "{{ foreign_key('zone_code', 'dim_zone', 'zone_code') }}",
        "{{ foreign_key('type_flux_code', 'dim_type_flux_region', 'type_flux_code') }}",
        "{{ foreign_key('nst_code', 'dim_marchandise', 'nst_code') }}",
        "{{ foreign_key('tonnes_qualite', 'dim_qualite', 'qualite') }}",
        "{{ foreign_key('tkm_qualite', 'dim_qualite', 'qualite') }}"
    ],
    indexes=[{'columns': ['niveau_agregation', 'temps_id']}, {'columns': ['zone_code']}]) }}
-- depends_on: {{ ref('dim_temps') }} {{ ref('dim_zone') }} {{ ref('dim_type_flux_region') }} {{ ref('dim_marchandise') }} {{ ref('dim_qualite') }}
select
    row_number() over (order by niveau_agregation, annee, zone_code, type_flux_code, nst_code nulls first)::bigint as fait_id,
    niveau_agregation,
    (annee * 100)::integer          as temps_id,
    zone_code,
    type_flux_code,
    coalesce(nst_code, 'TOUS')      as nst_code,
    tonnes, tonnes_publie, tonnes_qualite,
    tkm, tkm_publie, tkm_qualite,
    source_ligne
from {{ ref('stg_region_flux') }}
