{{ config(indexes=[{'columns': ['annee', 'trimestre'], 'unique': true}]) }}
-- Trafic national par trimestre complet (3 mois), dérivé des mois ; mesure sommée si connue les 3 mois.
with trimestres as (
    select annee, trimestre, min(periode) as debut,
           case when count(tonnes) = 3 then sum(tonnes) end as tonnes,
           case when count(tkm) = 3 then sum(tkm) end as tkm,
           case when count(trainskm) = 3 then sum(trainskm) end as trainskm,
           bool_or(tonnes_estimees) as tonnes_estimees,
           bool_or(trainskm_estimes) as trainskm_estimes
    from {{ ref('agg_periode_mensuelle') }}
    group by annee, trimestre
    having count(*) = 3
)
select
    annee, trimestre, annee || '-T' || trimestre as libelle, debut, tonnes, tkm, trainskm,
    tonnes_estimees, trainskm_estimes,
    round(tkm::numeric / nullif(tonnes, 0), 1) as distance_moyenne_km,
    case when lag(annee) over (partition by trimestre order by annee) = annee - 1 then
        {{ pct('tkm - lag(tkm) over (partition by trimestre order by annee)',
               'lag(tkm) over (partition by trimestre order by annee)') }} end as glissement_annuel_tkm_pct
from trimestres
