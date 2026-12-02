{{ config(post_hook=["{{ primary_key(['conditionnement_code']) }}"]) }}
select conditionnement_code, conditionnement_libelle, technique_groupe from {{ ref('ref_conditionnements') }}
