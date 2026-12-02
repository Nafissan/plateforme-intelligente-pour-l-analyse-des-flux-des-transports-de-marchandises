{{ config(indexes=[{'columns': ['annee'], 'unique': true}]) }}
-- Trafic national par année, 1980-2025, et indicateurs de performance : distance moyenne, charge moyenne
-- par train, indice (base 100 = var annee_base_indice), variation annuelle.
with annuel as (
    select t.annee, f.tonnes, f.tkm, f.trainskm, f.tonnes_qualite, f.tkm_qualite, f.trainskm_qualite
    from {{ ref('fait_transport') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    where f.niveau_agregation = 'total_annuel'
),
base as (select tkm as tkm_base from annuel where annee = {{ var('annee_base_indice') }})
select
    a.annee, a.tonnes, a.tkm, a.trainskm,
    round(a.tkm::numeric / nullif(a.tonnes, 0), 1)       as distance_moyenne_km,
    round(a.tkm::numeric / nullif(a.trainskm, 0), 1)     as charge_moyenne_t_par_train,
    {{ pct('a.tkm', 'b.tkm_base', 1) }}                  as indice_tkm_base100,
    case when lag(a.annee) over w = a.annee - 1 then {{ pct('a.tkm - lag(a.tkm) over w', 'lag(a.tkm) over w') }} end as variation_tkm_pct,
    case when lag(a.annee) over w = a.annee - 1 then {{ pct('a.tonnes - lag(a.tonnes) over w', 'lag(a.tonnes) over w') }} end as variation_tonnes_pct,
    a.tonnes_qualite, a.tkm_qualite, a.trainskm_qualite
from annuel a
left join base b on true
window w as (order by a.annee)
