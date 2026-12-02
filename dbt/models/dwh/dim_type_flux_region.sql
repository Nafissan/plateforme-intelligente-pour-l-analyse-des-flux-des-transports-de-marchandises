{{ config(post_hook=["{{ primary_key(['type_flux_code']) }}"]) }}
select type_flux_code, type_flux_libelle, description, compte_au_depart, compte_a_l_arrivee, est_international
from {{ ref('ref_types_flux_region') }}
