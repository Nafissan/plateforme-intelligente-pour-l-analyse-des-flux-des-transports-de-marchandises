{{ config(indexes=[{'columns': ['annee', 'rid_code'], 'unique': true}]) }}
-- Matières dangereuses par classe RID et par année, 2017-2025, et part du trafic total.
select
    t.annee, r.rid_code, r.rid_libelle, f.tonnes, f.tkm,
    {{ pct('f.tkm', 'tot.tkm', 3) }}           as part_tkm_total_pct,
    {{ pct('f.tonnes', 'tot.tonnes', 3) }}     as part_tonnes_total_pct,
    round(f.tkm::numeric / nullif(f.tonnes, 0), 1) as distance_moyenne_km
from {{ ref('fait_transport') }} f
join {{ ref('dim_temps') }} t using (temps_id)
join {{ ref('dim_matiere_dangereuse') }} r using (rid_code)
join {{ ref('fait_transport') }} tot on tot.temps_id = f.temps_id and tot.niveau_agregation = 'total_annuel'
where f.niveau_agregation = 'annuel_matieres_dangereuses'
