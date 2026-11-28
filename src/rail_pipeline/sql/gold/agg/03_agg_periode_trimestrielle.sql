-- Période : trafic national par trimestre, dérivé des mois. Seuls les trimestres complets (3 mois)
-- sont retenus, et une mesure n'est sommée que si elle est connue pour les 3 mois.
CREATE MATERIALIZED VIEW gold.agg_periode_trimestrielle AS
WITH trimestres AS (
    SELECT annee, trimestre,
           MIN(periode)                                         AS debut,
           COUNT(*)                                             AS nb_mois,
           CASE WHEN COUNT(tonnes)   = 3 THEN SUM(tonnes)   END AS tonnes,
           CASE WHEN COUNT(tkm)      = 3 THEN SUM(tkm)      END AS tkm,
           CASE WHEN COUNT(trainskm) = 3 THEN SUM(trainskm) END AS trainskm,
           BOOL_OR(tonnes_estimees)                             AS tonnes_estimees,
           BOOL_OR(trainskm_estimes)                            AS trainskm_estimes
    FROM gold.agg_periode_mensuelle
    GROUP BY annee, trimestre
    HAVING COUNT(*) = 3
)
SELECT
    annee,
    trimestre,
    annee || '-T' || trimestre                                  AS libelle,
    debut,
    tonnes,
    tkm,
    trainskm,
    tonnes_estimees,
    trainskm_estimes,
    ROUND(tkm::numeric / NULLIF(tonnes, 0), 1)                  AS distance_moyenne_km,
    CASE WHEN LAG(annee) OVER (PARTITION BY trimestre ORDER BY annee) = annee - 1 THEN
        ROUND(100.0 * (tkm - LAG(tkm) OVER (PARTITION BY trimestre ORDER BY annee))
              / NULLIF(LAG(tkm) OVER (PARTITION BY trimestre ORDER BY annee), 0), 2) END AS glissement_annuel_tkm_pct
FROM trimestres;

CREATE UNIQUE INDEX agg_periode_trimestrielle_pk ON gold.agg_periode_trimestrielle (annee, trimestre);
COMMENT ON MATERIALIZED VIEW gold.agg_periode_trimestrielle IS 'Trafic national par trimestre complet, dérivé des mois, et glissement annuel';
