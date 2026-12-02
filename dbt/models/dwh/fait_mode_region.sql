{{ config(
    post_hook=[
        "{{ primary_key(['temps_id', 'zone_code', 'mode_code']) }}",
        "{{ foreign_key('temps_id', 'dim_temps', 'temps_id') }}",
        "{{ foreign_key('zone_code', 'dim_zone', 'zone_code') }}",
        "{{ foreign_key('mode_code', 'dim_mode', 'mode_code') }}"
    ],
    indexes=[{'columns': ['mode_code', 'temps_id']}]) }}
-- depends_on: {{ ref('dim_temps') }} {{ ref('dim_zone') }} {{ ref('dim_mode') }}
select
    (annee * 100)::integer          as temps_id,
    zone_code,
    mode_code,
    'tkm_modes'::text               as source_id,
    tkm_complete::double precision  as tkm,
    tkm::double precision           as tkm_publie,
    tkm_qualite,
    zone_libelle_source,
    "_source_row"::integer          as source_ligne
from {{ source('staging', 'mode_region') }}
