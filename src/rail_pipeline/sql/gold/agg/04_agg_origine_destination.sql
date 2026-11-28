-- Origine / destination : trafic par type de flux et par année, 1980-2025.
-- Les parts ne sont calculées que si la mesure est connue pour tous les flux de l'année.
CREATE MATERIALIZED VIEW gold.agg_origine_destination AS
WITH nb_flux AS (
    SELECT COUNT(*) AS n FROM gold.dim_flux WHERE NOT est_membre_tous
),
od AS (
    SELECT t.annee, d.flux_id, d.flux_code, d.flux_libelle, d.origine, d.destination, d.perimetre, d.sens,
           d.est_international, f.tonnes, f.tkm, f.trainskm, f.tonnes_qualite, f.trainskm_qualite,
           SUM(f.tkm)    OVER (PARTITION BY t.annee) AS tkm_annee,    COUNT(f.tkm)    OVER (PARTITION BY t.annee) AS n_tkm,
           SUM(f.tonnes) OVER (PARTITION BY t.annee) AS tonnes_annee, COUNT(f.tonnes) OVER (PARTITION BY t.annee) AS n_tonnes
    FROM gold.fait_transport f
    JOIN gold.dim_temps t USING (temps_id)
    JOIN gold.dim_flux  d USING (flux_id)
    WHERE f.niveau_agregation = 'annuel_par_type'
)
SELECT
    od.annee, od.flux_id, od.flux_code, od.flux_libelle, od.origine, od.destination, od.perimetre, od.sens,
    od.est_international,
    od.tonnes,
    od.tkm,
    od.trainskm,
    CASE WHEN od.n_tkm    = nf.n THEN ROUND(100.0 * od.tkm    / NULLIF(od.tkm_annee, 0), 2)    END AS part_tkm_pct,
    CASE WHEN od.n_tonnes = nf.n THEN ROUND(100.0 * od.tonnes / NULLIF(od.tonnes_annee, 0), 2) END AS part_tonnes_pct,
    ROUND(od.tkm::numeric / NULLIF(od.tonnes, 0), 1)                     AS distance_moyenne_km,
    ROUND(od.tkm::numeric / NULLIF(od.trainskm, 0), 1)                   AS charge_moyenne_t_par_train,
    od.tonnes_qualite,
    od.trainskm_qualite
FROM od CROSS JOIN nb_flux nf;

CREATE UNIQUE INDEX agg_origine_destination_pk ON gold.agg_origine_destination (annee, flux_id);
CREATE INDEX agg_origine_destination_od_idx ON gold.agg_origine_destination (origine, destination, annee);
COMMENT ON MATERIALIZED VIEW gold.agg_origine_destination IS 'Trafic par origine et destination (type de flux) et par année, parts et indicateurs';
