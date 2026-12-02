{{ config(indexes=[{'columns': ['annee'], 'unique': true}]) }}
-- Conventionnel / combiné par année, 2016-2025 : volumes, part du combiné, unités intermodales (UTI).
-- Le conventionnel est la somme de CONV (jusqu'en 2018) ou de CONV_TE + CONV_WI (depuis 2019).
with p as (
    select t.annee,
           sum(f.tonnes) filter (where f.technique_groupe = 'CONV')    as conv_tonnes,
           sum(f.tonnes) filter (where f.technique_groupe = 'COMBINE') as combine_tonnes,
           sum(f.tkm)    filter (where f.technique_groupe = 'CONV')    as conv_tkm,
           sum(f.tkm)    filter (where f.technique_groupe = 'COMBINE') as combine_tkm,
           sum(f.tonnes) filter (where f.technique_code = 'CONV_TE')   as conv_trains_entiers_tonnes,
           sum(f.tonnes) filter (where f.technique_code = 'CONV_WI')   as conv_wagons_isoles_tonnes,
           sum(f.uti_ch) filter (where f.technique_groupe = 'COMBINE') as uti_chargees,
           sum(f.uti_v)  filter (where f.technique_groupe = 'COMBINE') as uti_vides,
           sum(f.uti_ch_evp) filter (where f.technique_groupe = 'COMBINE') as evp_charges,
           sum(f.uti_v_evp)  filter (where f.technique_groupe = 'COMBINE') as evp_vides
    from {{ ref('fait_technique') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    group by t.annee
)
select
    annee, conv_tonnes, combine_tonnes, conv_tkm, combine_tkm,
    conv_trains_entiers_tonnes, conv_wagons_isoles_tonnes,
    {{ pct('combine_tkm', 'conv_tkm + combine_tkm') }}               as part_combine_tkm_pct,
    {{ pct('combine_tonnes', 'conv_tonnes + combine_tonnes') }}      as part_combine_tonnes_pct,
    round(conv_tkm::numeric / nullif(conv_tonnes, 0), 1)             as distance_moyenne_conv_km,
    round(combine_tkm::numeric / nullif(combine_tonnes, 0), 1)       as distance_moyenne_combine_km,
    uti_chargees, uti_vides, evp_charges, evp_vides,
    {{ pct('uti_vides', 'uti_chargees + uti_vides') }}               as part_uti_vides_pct,
    round(combine_tonnes::numeric / nullif(uti_chargees, 0), 1)      as tonnes_par_uti_chargee
from p
