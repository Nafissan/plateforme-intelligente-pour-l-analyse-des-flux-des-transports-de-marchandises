{{ config(
    post_hook=[
        "{{ primary_key(['fait_id']) }}",
        "{{ unique_key(['temps_id', 'zone_orig_code', 'zone_dest_code', 'flux_code']) }}",
        "{{ foreign_key('temps_id', 'dim_temps', 'temps_id') }}",
        "{{ foreign_key('zone_orig_code', 'dim_zone', 'zone_code') }}",
        "{{ foreign_key('zone_dest_code', 'dim_zone', 'zone_code') }}",
        "{{ foreign_key('flux_code', 'dim_flux', 'flux_code') }}",
        "{{ foreign_key('tonnes_qualite', 'dim_qualite', 'qualite') }}",
        "{{ foreign_key('tkm_qualite', 'dim_qualite', 'qualite') }}"
    ],
    indexes=[{'columns': ['zone_orig_code', 'temps_id']}, {'columns': ['zone_dest_code', 'temps_id']}]) }}
-- depends_on: {{ ref('dim_temps') }} {{ ref('dim_zone') }} {{ ref('dim_flux') }} {{ ref('dim_qualite') }}
select
    row_number() over (order by annee, zone_orig, zone_dest, type_code)::bigint as fait_id,
    (annee * 100)::integer          as temps_id,
    zone_orig                       as zone_orig_code,
    zone_dest                       as zone_dest_code,
    type_code                       as flux_code,
    {{ mesure('tonnes') }},
    {{ mesure('tkm') }},
    "_source_row"::integer          as source_ligne_origine,
    "_source_row_dest"::integer     as source_ligne_destination
from {{ source('staging', 'flux_od') }}
