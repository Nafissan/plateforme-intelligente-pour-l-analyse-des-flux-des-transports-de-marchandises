{{ config(post_hook=["{{ primary_key(['rid_code']) }}"]) }}
select 'TOUS'::text as rid_code, 'Toutes marchandises, dangereuses ou non'::text as rid_libelle, true as est_membre_tous
union all
select rid_code, rid_libelle, false from {{ source('staging', 'dim_rid') }}
