-- Marchandise × origine/destination, 2016-2025. La ligne CONF regroupe les cellules confidentielles :
-- avec elle, les parts de chaque flux somment à 100 %. Les cellules confidentielles restent NULL.
CREATE MATERIALIZED VIEW gold.agg_marchandise_origine_destination AS
SELECT
    t.annee,
    fl.flux_id, fl.flux_code, fl.flux_libelle, fl.origine, fl.destination, fl.sens,
    m.marchandise_id, m.nst_code, m.nst_libelle, m.est_agregat_confidentiel,
    f.tonnes,
    f.tkm,
    ROUND(100.0 * f.tkm / NULLIF(SUM(f.tkm) OVER (PARTITION BY t.annee, fl.flux_id), 0), 2) AS part_tkm_dans_flux_pct,
    ROUND(100.0 * f.tonnes / NULLIF(SUM(f.tonnes) OVER (PARTITION BY t.annee, fl.flux_id), 0), 2) AS part_tonnes_dans_flux_pct,
    f.tkm_qualite                                                                AS qualite
FROM gold.fait_transport f
JOIN gold.dim_temps       t  USING (temps_id)
JOIN gold.dim_flux        fl USING (flux_id)
JOIN gold.dim_marchandise m  USING (marchandise_id)
WHERE f.niveau_agregation = 'annuel_type_marchandise';

CREATE UNIQUE INDEX agg_marchandise_origine_destination_pk
    ON gold.agg_marchandise_origine_destination (annee, flux_id, marchandise_id);
CREATE INDEX agg_marchandise_origine_destination_nst_idx
    ON gold.agg_marchandise_origine_destination (marchandise_id, annee);
COMMENT ON MATERIALIZED VIEW gold.agg_marchandise_origine_destination IS 'Trafic par marchandise et par origine/destination ; CONF = cellules confidentielles agrégées';
