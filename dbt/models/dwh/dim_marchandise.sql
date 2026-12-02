{{ config(post_hook=["{{ primary_key(['nst_code']) }}"]) }}
select 'TOUS'::text as nst_code, 'Toutes marchandises'::text as nst_libelle, null::text as groupe_code,
       null::text as groupe_libelle, 'NST 2007'::text as nomenclature, false as est_agregat_confidentiel,
       true as est_membre_tous
union all
select m.nst_2_code, m.nst_2_libelle, g.groupe_code, rg.groupe_libelle, 'NST 2007', m.nst_2_code = 'CONF', false
from {{ source('staging', 'dim_marchandise_nst') }} m
left join {{ ref('ref_nst_groupe') }} g on g.nst_code = m.nst_2_code
left join {{ ref('ref_groupes_nst') }} rg on rg.groupe_code = g.groupe_code
