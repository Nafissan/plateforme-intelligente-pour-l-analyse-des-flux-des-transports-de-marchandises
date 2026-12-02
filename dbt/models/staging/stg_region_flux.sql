-- Fichier par type de flux : total par région et type de flux, et détail par marchandise.
select 'total'::text as niveau_agregation, annee::smallint as annee, region_code as zone_code, type_flux_code,
       null::text as nst_code, {{ mesure('tonnes') }}, {{ mesure('tkm') }}, "_source_row"::integer as source_ligne
from {{ source('staging', 'region_flux') }}
union all
select 'nst', annee::smallint, region_code, type_flux_code,
       nst_code, {{ mesure('tonnes') }}, {{ mesure('tkm') }}, "_source_row"::integer
from {{ source('staging', 'region_flux_nst') }}
