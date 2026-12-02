{{ config(post_hook=["{{ primary_key(['groupe_code']) }}"]) }}
select 'TOUS'::text as groupe_code, 'Toutes marchandises'::text as groupe_libelle, false as est_agregat_confidentiel,
       true as est_membre_tous
union all
select groupe_code, groupe_libelle, false, false from {{ ref('ref_groupes_nst') }}
union all
select 'CONF', 'Confidentiel (agrégé)', true, false
