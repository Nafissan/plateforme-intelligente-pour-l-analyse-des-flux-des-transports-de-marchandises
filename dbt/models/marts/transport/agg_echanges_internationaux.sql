{{ config(indexes=[{'columns': ['annee'], 'unique': true}]) }}
-- Importations (entrant), exportations (sortant), transit, solde et part de l'international, par année.
with pivot as (
    select annee,
           sum(tonnes) filter (where sens = 'Importation') as import_tonnes,
           sum(tonnes) filter (where sens = 'Exportation') as export_tonnes,
           sum(tonnes) filter (where sens = 'Transit')     as transit_tonnes,
           sum(tkm)    filter (where sens = 'Importation') as import_tkm,
           sum(tkm)    filter (where sens = 'Exportation') as export_tkm,
           sum(tkm)    filter (where sens = 'Transit')     as transit_tkm,
           sum(tkm)    filter (where sens = 'Interne')     as interieur_tkm
    from {{ ref('agg_origine_destination') }}
    group by annee
)
select
    annee, import_tonnes, export_tonnes, transit_tonnes, export_tonnes - import_tonnes as solde_tonnes,
    import_tkm, export_tkm, transit_tkm, export_tkm - import_tkm as solde_tkm,
    {{ pct('import_tkm + export_tkm + transit_tkm', 'import_tkm + export_tkm + transit_tkm + interieur_tkm') }} as part_international_tkm_pct,
    {{ pct('export_tonnes', 'import_tonnes', 1) }}                                                           as taux_couverture_tonnes_pct
from pivot
