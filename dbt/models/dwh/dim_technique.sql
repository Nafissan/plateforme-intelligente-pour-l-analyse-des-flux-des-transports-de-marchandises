{{ config(post_hook=["{{ primary_key(['technique_code']) }}"]) }}
select technique_code, technique_libelle, technique_groupe, annee_debut, annee_fin from {{ ref('ref_techniques') }}
