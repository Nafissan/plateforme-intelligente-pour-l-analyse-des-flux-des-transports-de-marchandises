{{ config(indexes=[{'columns': ['annee', 'sens', 'zone_code', 'nst_code'], 'unique': true}, {'columns': ['nst_code', 'annee']}]) }}
-- Marchandises chargées (sens = origine) ou déchargées (sens = destination) dans chaque zone, 2016-2025.
-- Part dans la zone calculée seulement si le total de la zone est connu. CONF = cellules confidentielles.
select
    t.annee, f.sens, f.zone_code, z.zone_libelle, z.type_zone,
    f.nst_code, m.nst_libelle, m.groupe_code, m.groupe_libelle, m.est_agregat_confidentiel,
    f.tonnes, f.tkm,
    {{ pct('f.tonnes', 'tot.tonnes') }}                                                    as part_tonnes_dans_zone_pct,
    rank() over (partition by t.annee, f.sens, f.zone_code order by f.tonnes desc nulls last) as rang_dans_zone,
    f.tonnes_qualite
from {{ ref('fait_region') }} f
join {{ ref('dim_temps') }} t using (temps_id)
join {{ ref('dim_zone') }} z using (zone_code)
join {{ ref('dim_marchandise') }} m using (nst_code)
left join {{ ref('fait_region') }} tot
       on tot.niveau_agregation = 'total' and tot.temps_id = f.temps_id and tot.sens = f.sens and tot.zone_code = f.zone_code
where f.niveau_agregation = 'nst'
