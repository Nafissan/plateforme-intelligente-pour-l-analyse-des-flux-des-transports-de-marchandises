{{ config(indexes=[{'columns': ['annee', 'nst_code'], 'unique': true}, {'columns': ['nst_code', 'annee']}]) }}
-- Trafic par division de marchandises NST et par année, 2008-2025 : parts et rang.
-- Les tonnes manquent en 2008-2015 (sauf zéros déduits) : utiliser part_tkm_pct sur toute la période.
with m as (
    select t.annee, d.nst_code, d.nst_libelle, d.groupe_code, d.groupe_libelle, f.tonnes, f.tkm, f.tonnes_qualite,
           sum(f.tkm) over (partition by t.annee) as tkm_annee, count(f.tkm) over (partition by t.annee) as n_tkm,
           sum(f.tonnes) over (partition by t.annee) as tonnes_annee, count(f.tonnes) over (partition by t.annee) as n_tonnes,
           count(*) over (partition by t.annee) as n
    from {{ ref('fait_transport') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    join {{ ref('dim_marchandise') }} d using (nst_code)
    where f.niveau_agregation = 'annuel_par_marchandise'
)
select
    annee, nst_code, nst_libelle, groupe_code, groupe_libelle, tonnes, tkm,
    case when n_tkm = n then {{ pct('tkm', 'tkm_annee') }} end          as part_tkm_pct,
    case when n_tonnes = n then {{ pct('tonnes', 'tonnes_annee') }} end as part_tonnes_pct,
    rank() over (partition by annee order by tkm desc nulls last)       as rang_tkm,
    round(tkm::numeric / nullif(tonnes, 0), 1)                          as distance_moyenne_km,
    tonnes_qualite
from m
