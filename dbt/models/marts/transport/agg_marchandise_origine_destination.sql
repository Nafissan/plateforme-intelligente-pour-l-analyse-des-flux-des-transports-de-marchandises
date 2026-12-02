{{ config(indexes=[{'columns': ['annee', 'flux_code', 'nst_code'], 'unique': true}, {'columns': ['nst_code', 'annee']}]) }}
-- Marchandise × type de flux, 2016-2025. La ligne CONF regroupe les cellules confidentielles : avec elle,
-- les parts de chaque flux somment à 100 %. Les cellules confidentielles restent NULL.
select
    t.annee, fl.flux_code, fl.flux_libelle, fl.origine, fl.destination, fl.sens,
    m.nst_code, m.nst_libelle, m.groupe_code, m.est_agregat_confidentiel,
    f.tonnes, f.tkm,
    {{ pct('f.tkm', 'sum(f.tkm) over (partition by t.annee, fl.flux_code)') }}       as part_tkm_dans_flux_pct,
    {{ pct('f.tonnes', 'sum(f.tonnes) over (partition by t.annee, fl.flux_code)') }} as part_tonnes_dans_flux_pct,
    f.tkm_qualite as qualite
from {{ ref('fait_transport') }} f
join {{ ref('dim_temps') }} t using (temps_id)
join {{ ref('dim_flux') }} fl using (flux_code)
join {{ ref('dim_marchandise') }} m using (nst_code)
where f.niveau_agregation = 'annuel_type_marchandise'
