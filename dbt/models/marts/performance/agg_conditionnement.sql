{{ config(indexes=[{'columns': ['annee', 'conditionnement_code'], 'unique': true}]) }}
-- Trafic par conditionnement, 2020-2025, et part de chaque conditionnement dans le combiné.
select
    t.annee, f.conditionnement_code, c.conditionnement_libelle, f.technique_groupe,
    f.tonnes, f.tkm, f.uti_ch as uti_chargees, f.uti_v as uti_vides, f.uti_ch_evp as evp_charges, f.uti_v_evp as evp_vides,
    case when f.technique_groupe = 'COMBINE' then
        {{ pct('f.tonnes', "sum(f.tonnes) filter (where f.technique_groupe = 'COMBINE') over (partition by t.annee)") }}
    end                                                                         as part_dans_combine_tonnes_pct,
    {{ pct('f.tonnes', 'sum(f.tonnes) over (partition by t.annee)') }}           as part_tonnes_pct,
    round(f.tkm::numeric / nullif(f.tonnes, 0), 1)                              as distance_moyenne_km
from {{ ref('fait_conditionnement') }} f
join {{ ref('dim_temps') }} t using (temps_id)
join {{ ref('dim_conditionnement') }} c using (conditionnement_code)
