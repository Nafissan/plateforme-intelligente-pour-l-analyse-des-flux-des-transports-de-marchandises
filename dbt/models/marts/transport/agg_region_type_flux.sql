{{ config(indexes=[{'columns': ['annee', 'zone_code'], 'unique': true}]) }}
-- Trafic de chaque région française par type de flux, 2016-2025 (une colonne par type), et indicateurs :
-- part du trafic interne au départ, ouverture internationale. Une colonne est NULL si la valeur est secrète.
with p as (
    select t.annee, f.zone_code,
           max(f.tonnes) filter (where type_flux_code = '11') as interne_tonnes,
           max(f.tonnes) filter (where type_flux_code = '12') as national_entrant_tonnes,
           max(f.tonnes) filter (where type_flux_code = '13') as national_sortant_tonnes,
           max(f.tonnes) filter (where type_flux_code = '20') as international_entrant_tonnes,
           max(f.tonnes) filter (where type_flux_code = '30') as international_sortant_tonnes
    from {{ ref('fait_region_flux') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    where f.niveau_agregation = 'total'
    group by t.annee, f.zone_code
)
select
    p.annee, p.zone_code, z.zone_libelle,
    interne_tonnes, national_entrant_tonnes, national_sortant_tonnes,
    international_entrant_tonnes, international_sortant_tonnes,
    interne_tonnes + national_sortant_tonnes + international_sortant_tonnes  as depart_tonnes,
    interne_tonnes + national_entrant_tonnes + international_entrant_tonnes  as arrivee_tonnes,
    {{ pct('interne_tonnes', 'interne_tonnes + national_sortant_tonnes + international_sortant_tonnes') }} as part_interne_au_depart_pct,
    {{ pct('international_entrant_tonnes + international_sortant_tonnes',
           'interne_tonnes + national_entrant_tonnes + national_sortant_tonnes + international_entrant_tonnes + international_sortant_tonnes') }}
                                                                              as part_international_pct
from p join {{ ref('dim_zone') }} z using (zone_code)
