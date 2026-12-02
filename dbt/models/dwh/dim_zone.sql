{{ config(post_hook=["{{ primary_key(['zone_code']) }}"],
          indexes=[{'columns': ['type_zone']}]) }}
select zone_code, zone_libelle, type_zone, pays_code, est_france, zone_code = 'CONF' as est_agregat_confidentiel
from {{ ref('ref_zones') }}
