{{ config(indexes=[{'columns': ['temps_id'], 'unique': true}, {'columns': ['annee', 'mois']}]) }}
-- Trafic national par mois, 1994-2025 (somme des types de trafic du niveau mensuel). Une mesure n'est
-- sommée que si elle est connue pour tous les types du mois : sinon NULL, jamais une somme partielle.
with nb_flux as (
    select count(*) as n from {{ ref('dim_flux') }} where not est_membre_tous
),
mois as (
    select t.temps_id, t.annee, t.semestre, t.trimestre, t.mois, t.mois_libelle, t.date_debut as periode,
           sum(f.tonnes) as tonnes, count(f.tonnes) as n_tonnes,
           sum(f.tkm) as tkm, count(f.tkm) as n_tkm,
           sum(f.trainskm) as trainskm, count(f.trainskm) as n_trainskm,
           bool_or(f.tonnes_qualite = 'estimee') as tonnes_estimees,
           bool_or(f.trainskm_qualite = 'estimee') as trainskm_estimes
    from {{ ref('fait_transport') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    where f.niveau_agregation = 'mensuel_par_type'
    group by t.temps_id, t.annee, t.semestre, t.trimestre, t.mois, t.mois_libelle, t.date_debut
),
complet as (
    select m.*,
           case when m.n_tonnes = nf.n then m.tonnes end as tonnes_total,
           case when m.n_tkm = nf.n then m.tkm end as tkm_total,
           case when m.n_trainskm = nf.n then m.trainskm end as trainskm_total
    from mois m cross join nb_flux nf
)
select
    temps_id, periode, annee, semestre, trimestre, mois, mois_libelle,
    tonnes_total as tonnes, tkm_total as tkm, trainskm_total as trainskm,
    tonnes_estimees, trainskm_estimes,
    round(tkm_total::numeric / nullif(tonnes_total, 0), 1)                                   as distance_moyenne_km,
    -- 100 = mois moyen de l'année ; > 100 : mois plus chargé que la moyenne
    round(100.0 * tkm_total / nullif(avg(tkm_total) over (partition by annee), 0), 1)        as indice_saisonnier_tkm,
    case when lag(annee) over (partition by mois order by annee) = annee - 1 then
        {{ pct('tkm_total - lag(tkm_total) over (partition by mois order by annee)',
               'lag(tkm_total) over (partition by mois order by annee)') }} end              as glissement_annuel_tkm_pct
from complet
