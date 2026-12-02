{{ config(indexes=[{'columns': ['annee', 'zone_code'], 'unique': true}, {'columns': ['zone_code', 'annee']}]) }}
-- Trafic de chaque zone par année, 2016-2025 : tonnes chargées (zone d'origine) et déchargées (zone de
-- destination), solde et part du total national. La zone CONF regroupe les zones confidentielles :
-- avec elle, la somme des zones = le total national. Une valeur secrète reste NULL.
with z as (
    select t.annee, f.zone_code,
           max(f.tonnes)   filter (where f.sens = 'origine')      as tonnes_chargees,
           max(f.tonnes)   filter (where f.sens = 'destination')  as tonnes_dechargees,
           max(f.tkm)      filter (where f.sens = 'origine')      as tkm_au_depart,
           max(f.tkm)      filter (where f.sens = 'destination')  as tkm_a_l_arrivee,
           max(f.tonnes_qualite) filter (where f.sens = 'origine')     as qualite_chargees,
           max(f.tonnes_qualite) filter (where f.sens = 'destination') as qualite_dechargees
    from {{ ref('fait_region') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    where f.niveau_agregation = 'total'
    group by t.annee, f.zone_code
),
nat as (
    select t.annee, f.tonnes as tonnes_nationales
    from {{ ref('fait_transport') }} f join {{ ref('dim_temps') }} t using (temps_id)
    where f.niveau_agregation = 'total_annuel'
)
select
    z.annee, z.zone_code, d.zone_libelle, d.type_zone, d.est_france,
    z.tonnes_chargees, z.tonnes_dechargees,
    z.tonnes_chargees - z.tonnes_dechargees                           as solde_tonnes,
    z.tkm_au_depart, z.tkm_a_l_arrivee,
    {{ pct('z.tonnes_chargees', 'n.tonnes_nationales') }}             as part_nationale_chargees_pct,
    {{ pct('z.tonnes_dechargees', 'n.tonnes_nationales') }}           as part_nationale_dechargees_pct,
    rank() over (partition by z.annee order by z.tonnes_chargees desc nulls last) as rang_chargees,
    z.qualite_chargees, z.qualite_dechargees
from z
join {{ ref('dim_zone') }} d using (zone_code)
left join nat n using (annee)
