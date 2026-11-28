-- Marchandise : trafic par groupe NST et par année, 2008-2025, part et rang.
-- Les tonnes manquent en 2008-2015 (sauf zéros déduits) : utiliser part_tkm_pct sur toute la période.
CREATE MATERIALIZED VIEW gold.agg_marchandise AS
WITH m AS (
    SELECT t.annee, d.marchandise_id, d.nst_code, d.nst_libelle,
           f.tonnes, f.tkm, f.tonnes_qualite,
           SUM(f.tkm)    OVER (PARTITION BY t.annee) AS tkm_annee,    COUNT(f.tkm)    OVER (PARTITION BY t.annee) AS n_tkm,
           SUM(f.tonnes) OVER (PARTITION BY t.annee) AS tonnes_annee, COUNT(f.tonnes) OVER (PARTITION BY t.annee) AS n_tonnes,
           COUNT(*)      OVER (PARTITION BY t.annee) AS n
    FROM gold.fait_transport f
    JOIN gold.dim_temps       t USING (temps_id)
    JOIN gold.dim_marchandise d USING (marchandise_id)
    WHERE f.niveau_agregation = 'annuel_par_marchandise'
)
SELECT
    annee, marchandise_id, nst_code, nst_libelle,
    tonnes,
    tkm,
    CASE WHEN n_tkm    = n THEN ROUND(100.0 * tkm    / NULLIF(tkm_annee, 0), 2)    END AS part_tkm_pct,
    CASE WHEN n_tonnes = n THEN ROUND(100.0 * tonnes / NULLIF(tonnes_annee, 0), 2) END AS part_tonnes_pct,
    RANK() OVER (PARTITION BY annee ORDER BY tkm DESC NULLS LAST)                      AS rang_tkm,
    ROUND(tkm::numeric / NULLIF(tonnes, 0), 1)                                         AS distance_moyenne_km,
    tonnes_qualite
FROM m;

CREATE UNIQUE INDEX agg_marchandise_pk ON gold.agg_marchandise (annee, marchandise_id);
CREATE INDEX agg_marchandise_nst_idx ON gold.agg_marchandise (nst_code, annee);
COMMENT ON MATERIALIZED VIEW gold.agg_marchandise IS 'Trafic par groupe de marchandises NST et par année : parts, rang et distance moyenne';
