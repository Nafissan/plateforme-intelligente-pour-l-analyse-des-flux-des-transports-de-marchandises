{{ config(indexes=[{'columns': ['temps_id', 'flux_code'], 'unique': true}, {'columns': ['flux_code', 'periode']}]) }}
-- Trafic par type de flux et par mois, 1994-2025, avec la saisonnalité propre à chaque flux.
select
    t.temps_id, t.date_debut as periode, t.annee, t.trimestre, t.mois,
    d.flux_code, d.flux_libelle, d.origine, d.destination, d.sens,
    f.tonnes, f.tkm, f.trainskm, f.tonnes_qualite, f.trainskm_qualite,
    round(100.0 * f.tkm / nullif(avg(f.tkm) over (partition by t.annee, d.flux_code), 0), 1) as indice_saisonnier_tkm
from {{ ref('fait_transport') }} f
join {{ ref('dim_temps') }} t using (temps_id)
join {{ ref('dim_flux') }} d using (flux_code)
where f.niveau_agregation = 'mensuel_par_type'
