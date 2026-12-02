{{ config(post_hook=["{{ primary_key(['flux_code']) }}"]) }}
select 'TOUS'::text as flux_code, 'Tous flux'::text as flux_libelle, 'Toutes'::text as origine,
       'Toutes'::text as destination, 'Tous'::text as perimetre, 'Tous'::text as sens,
       null::boolean as est_international, true as est_membre_tous
union all
select t.type_code, t.type_libelle, r.origine, r.destination, r.perimetre, r.sens, r.est_international, false
from {{ source('staging', 'dim_type_trafic') }} t
left join {{ ref('ref_types_trafic') }} r on r.flux_code = t.type_code
