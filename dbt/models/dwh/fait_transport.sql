{{ config(
    post_hook=[
        "{{ primary_key(['fait_id']) }}",
        "{{ unique_key(['temps_id', 'flux_code', 'nst_code', 'rid_code', 'mode_code']) }}",
        "{{ foreign_key('temps_id', 'dim_temps', 'temps_id') }}",
        "{{ foreign_key('flux_code', 'dim_flux', 'flux_code') }}",
        "{{ foreign_key('nst_code', 'dim_marchandise', 'nst_code') }}",
        "{{ foreign_key('rid_code', 'dim_matiere_dangereuse', 'rid_code') }}",
        "{{ foreign_key('mode_code', 'dim_mode', 'mode_code') }}",
        "{{ foreign_key('source_id', 'dim_source', 'source_id') }}",
        "{{ foreign_key('tonnes_qualite', 'dim_qualite', 'qualite') }}",
        "{{ foreign_key('tkm_qualite', 'dim_qualite', 'qualite') }}",
        "{{ foreign_key('trainskm_qualite', 'dim_qualite', 'qualite') }}"
    ],
    indexes=[
        {'columns': ['niveau_agregation', 'temps_id']},
        {'columns': ['flux_code']}, {'columns': ['nst_code']}, {'columns': ['rid_code']}
    ]) }}
-- depends_on: {{ ref('dim_temps') }} {{ ref('dim_flux') }} {{ ref('dim_marchandise') }} {{ ref('dim_matiere_dangereuse') }}
-- depends_on: {{ ref('dim_mode') }} {{ ref('dim_source') }} {{ ref('dim_qualite') }}
-- Les niveaux qui ne détaillent pas une dimension pointent vers son membre TOUS.
select
    row_number() over (order by niveau_agregation, annee, mois nulls first, type_code nulls first,
                       nst_code nulls first, rid_code nulls first)::bigint as fait_id,
    niveau_agregation,
    (annee * 100 + coalesce(mois, 0))::integer                     as temps_id,
    coalesce(type_code, 'TOUS')                                    as flux_code,
    coalesce(nst_code, 'TOUS')                                     as nst_code,
    coalesce(rid_code, 'TOUS')                                     as rid_code,
    'FER'::text                                                    as mode_code,
    'rail_annuel'::text                                            as source_id,
    tonnes, tonnes_publie, tonnes_qualite,
    tkm, tkm_publie, tkm_qualite,
    trainskm, trainskm_publie, trainskm_qualite,
    source_ligne
from {{ ref('stg_annuel') }}
