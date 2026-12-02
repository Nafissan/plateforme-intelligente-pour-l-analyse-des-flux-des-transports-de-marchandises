{{ config(post_hook=["{{ primary_key(['qualite']) }}"]) }}
select qualite, a_une_valeur, description from {{ ref('ref_qualites') }}
