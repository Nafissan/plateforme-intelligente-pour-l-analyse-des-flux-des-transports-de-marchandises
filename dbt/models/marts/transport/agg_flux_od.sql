{{ config(indexes=[{'columns': ['annee', 'zone_orig_code', 'zone_dest_code', 'flux_code'], 'unique': true},
                   {'columns': ['zone_orig_code', 'annee']}, {'columns': ['zone_dest_code', 'annee']}]) }}
-- Matrice origine-destination entre zones (régions françaises, pays), 2016-2025, avec libellés et part de
-- chaque relation dans le type de trafic de l'année. CONF -> CONF : flux confidentiels agrégés.
select
    t.annee,
    f.zone_orig_code, o.zone_libelle as zone_orig_libelle, o.est_france as orig_en_france,
    f.zone_dest_code, d.zone_libelle as zone_dest_libelle, d.est_france as dest_en_france,
    f.flux_code, fl.flux_libelle, fl.sens,
    f.tonnes, f.tkm,
    round(f.tkm::numeric / nullif(f.tonnes, 0), 1)                                         as distance_moyenne_km,
    {{ pct('f.tonnes', 'sum(f.tonnes) over (partition by t.annee, f.flux_code)') }}        as part_tonnes_dans_type_pct,
    f.tonnes_qualite, f.tkm_qualite
from {{ ref('fait_flux_od') }} f
join {{ ref('dim_temps') }} t using (temps_id)
join {{ ref('dim_zone') }} o on o.zone_code = f.zone_orig_code
join {{ ref('dim_zone') }} d on d.zone_code = f.zone_dest_code
join {{ ref('dim_flux') }} fl using (flux_code)
