-- Échanges internationaux par année : importations (entrant), exportations (sortant), transit,
-- solde et part de l'international dans le trafic. Pivot de agg_origine_destination.
CREATE MATERIALIZED VIEW gold.agg_echanges_internationaux AS
WITH pivot AS (
    SELECT annee,
           SUM(tonnes) FILTER (WHERE sens = 'Importation') AS import_tonnes,
           SUM(tonnes) FILTER (WHERE sens = 'Exportation') AS export_tonnes,
           SUM(tonnes) FILTER (WHERE sens = 'Transit')     AS transit_tonnes,
           SUM(tonnes) FILTER (WHERE sens = 'Interne')     AS interieur_tonnes,
           SUM(tkm)    FILTER (WHERE sens = 'Importation') AS import_tkm,
           SUM(tkm)    FILTER (WHERE sens = 'Exportation') AS export_tkm,
           SUM(tkm)    FILTER (WHERE sens = 'Transit')     AS transit_tkm,
           SUM(tkm)    FILTER (WHERE sens = 'Interne')     AS interieur_tkm
    FROM gold.agg_origine_destination
    GROUP BY annee
)
SELECT
    annee,
    import_tonnes,
    export_tonnes,
    transit_tonnes,
    export_tonnes - import_tonnes                                                      AS solde_tonnes,
    import_tkm,
    export_tkm,
    transit_tkm,
    export_tkm - import_tkm                                                            AS solde_tkm,
    ROUND(100.0 * (import_tkm + export_tkm + transit_tkm)
          / NULLIF(import_tkm + export_tkm + transit_tkm + interieur_tkm, 0), 2)       AS part_international_tkm_pct,
    ROUND(100.0 * export_tonnes / NULLIF(import_tonnes, 0), 1)                         AS taux_couverture_tonnes_pct
FROM pivot;

CREATE UNIQUE INDEX agg_echanges_internationaux_pk ON gold.agg_echanges_internationaux (annee);
COMMENT ON MATERIALIZED VIEW gold.agg_echanges_internationaux IS 'Importations, exportations, transit, solde (export - import) et part de l''international, par année';
