{{ config(post_hook=["{{ primary_key(['temps_id']) }}"],
          indexes=[{'columns': ['annee', 'granularite']}]) }}
-- temps_id = AAAAMM, et AAAA00 pour une année entière.
with annees as (
    select annee from {{ ref('stg_annuel') }}
    union select annee from {{ ref('stg_region') }}
    union select annee::smallint from {{ source('staging', 'flux_od') }}
    union select annee from {{ ref('stg_region_flux') }}
    union select annee::smallint from {{ source('staging', 'technique') }}
    union select annee::smallint from {{ source('staging', 'conditionnement') }}
    union select annee::smallint from {{ source('staging', 'mode_region') }}
),
mois as (
    select distinct annee, mois from {{ ref('stg_annuel') }} where mois is not null
),
noms(mois, mois_libelle) as (
    values (1, 'janvier'), (2, 'février'), (3, 'mars'), (4, 'avril'), (5, 'mai'), (6, 'juin'), (7, 'juillet'),
           (8, 'août'), (9, 'septembre'), (10, 'octobre'), (11, 'novembre'), (12, 'décembre')
),
lignes as (
    select annee * 100 as temps_id, 'annee'::text as granularite, annee, null::smallint as semestre,
           null::smallint as trimestre, null::smallint as mois, null::text as mois_libelle,
           make_date(annee, 1, 1) as date_debut, make_date(annee, 12, 31) as date_fin, annee::text as libelle
    from annees
    union all
    select m.annee * 100 + m.mois, 'mois', m.annee, ((m.mois - 1) / 6 + 1)::smallint, ((m.mois - 1) / 3 + 1)::smallint,
           m.mois, n.mois_libelle, make_date(m.annee, m.mois, 1),
           (make_date(m.annee, m.mois, 1) + interval '1 month - 1 day')::date, n.mois_libelle || ' ' || m.annee
    from mois m join noms n on n.mois = m.mois
)
select temps_id::integer, granularite, annee::smallint, semestre, trimestre, mois, mois_libelle, date_debut, date_fin,
       (date_fin - date_debut + 1)::smallint as nb_jours, (annee / 10 * 10)::smallint as decennie, libelle
from lignes
