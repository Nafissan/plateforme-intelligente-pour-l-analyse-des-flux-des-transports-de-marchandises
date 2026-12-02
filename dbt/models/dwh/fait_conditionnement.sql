{{ config(
    post_hook=[
        "{{ primary_key(['temps_id', 'conditionnement_code']) }}",
        "{{ foreign_key('temps_id', 'dim_temps', 'temps_id') }}",
        "{{ foreign_key('conditionnement_code', 'dim_conditionnement', 'conditionnement_code') }}",
        "{{ foreign_key('tonnes_qualite', 'dim_qualite', 'qualite') }}",
        "{{ foreign_key('uti_ch_qualite', 'dim_qualite', 'qualite') }}"
    ]) }}
-- depends_on: {{ ref('dim_temps') }} {{ ref('dim_conditionnement') }} {{ ref('dim_qualite') }}
select
    (annee * 100)::integer          as temps_id,
    conditionnement_code,
    technique_groupe,
    {{ mesure('tonnes') }},
    {{ mesure('tkm') }},
    {{ mesure('uti_ch') }},
    {{ mesure('uti_v') }},
    {{ mesure('uti_ch_evp') }},
    {{ mesure('uti_v_evp') }},
    "_source_row"::integer          as source_ligne
from {{ source('staging', 'conditionnement') }}
