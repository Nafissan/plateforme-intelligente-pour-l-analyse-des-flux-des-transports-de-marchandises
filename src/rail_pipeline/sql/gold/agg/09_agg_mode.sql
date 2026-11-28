-- Mode de transport par année et part modale. La source ne couvre que le ferroviaire (part = 100 %) :
-- cet agrégat est prêt pour l'ajout d'autres modes dans dim_mode et fait_transport.
CREATE MATERIALIZED VIEW gold.agg_mode AS
SELECT
    t.annee,
    mo.mode_id, mo.mode_code, mo.mode_libelle, mo.categorie,
    f.tonnes,
    f.tkm,
    ROUND(100.0 * f.tkm    / NULLIF(SUM(f.tkm)    OVER (PARTITION BY t.annee), 0), 2) AS part_modale_tkm_pct,
    ROUND(100.0 * f.tonnes / NULLIF(SUM(f.tonnes) OVER (PARTITION BY t.annee), 0), 2) AS part_modale_tonnes_pct
FROM gold.fait_transport f
JOIN gold.dim_temps t  USING (temps_id)
JOIN gold.dim_mode  mo USING (mode_id)
WHERE f.niveau_agregation = 'total_annuel';

CREATE UNIQUE INDEX agg_mode_pk ON gold.agg_mode (annee, mode_id);
COMMENT ON MATERIALIZED VIEW gold.agg_mode IS 'Trafic par mode de transport et part modale (ferroviaire seulement dans la source actuelle)';
