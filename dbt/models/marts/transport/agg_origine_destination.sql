{{ config(indexes=[{'columns': ['annee', 'flux_code'], 'unique': true}, {'columns': ['origine', 'destination', 'annee']}]) }}
-- Trafic par type de flux (origine / destination) et par année, 1980-2025. Les parts ne sont calculées
-- que si la mesure est connue pour tous les flux de l'année.
with nb_flux as (
    select count(*) as n from {{ ref('dim_flux') }} where not est_membre_tous
),
od as (
    select t.annee, d.flux_code, d.flux_libelle, d.origine, d.destination, d.perimetre, d.sens, d.est_international,
           f.tonnes, f.tkm, f.trainskm, f.tonnes_qualite, f.trainskm_qualite,
           sum(f.tkm) over (partition by t.annee) as tkm_annee, count(f.tkm) over (partition by t.annee) as n_tkm,
           sum(f.tonnes) over (partition by t.annee) as tonnes_annee, count(f.tonnes) over (partition by t.annee) as n_tonnes
    from {{ ref('fait_transport') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    join {{ ref('dim_flux') }} d using (flux_code)
    where f.niveau_agregation = 'annuel_par_type'
)
select
    od.annee, od.flux_code, od.flux_libelle, od.origine, od.destination, od.perimetre, od.sens, od.est_international,
    od.tonnes, od.tkm, od.trainskm,
    case when od.n_tkm = nf.n then {{ pct('od.tkm', 'od.tkm_annee') }} end          as part_tkm_pct,
    case when od.n_tonnes = nf.n then {{ pct('od.tonnes', 'od.tonnes_annee') }} end as part_tonnes_pct,
    round(od.tkm::numeric / nullif(od.tonnes, 0), 1)                                 as distance_moyenne_km,
    round(od.tkm::numeric / nullif(od.trainskm, 0), 1)                               as charge_moyenne_t_par_train,
    od.tonnes_qualite, od.trainskm_qualite
from od cross join nb_flux nf
