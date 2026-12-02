{{ config(post_hook=["{{ primary_key(['mode_code']) }}"]) }}
select mode_code, mode_libelle, categorie from {{ ref('ref_modes') }}
