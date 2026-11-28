-- Origine / destination par mois, 1994-2025, avec saisonnalité propre à chaque flux.
CREATE MATERIALIZED VIEW gold.agg_origine_destination_mensuelle AS
SELECT
    t.temps_id,
    t.date_debut                                                 AS periode,
    t.annee,
    t.trimestre,
    t.mois,
    d.flux_id, d.flux_code, d.flux_libelle, d.origine, d.destination, d.sens,
    f.tonnes,
    f.tkm,
    f.trainskm,
    f.tonnes_qualite,
    f.trainskm_qualite,
    ROUND(100.0 * f.tkm / NULLIF(AVG(f.tkm) OVER (PARTITION BY t.annee, d.flux_id), 0), 1) AS indice_saisonnier_tkm
FROM gold.fait_transport f
JOIN gold.dim_temps t USING (temps_id)
JOIN gold.dim_flux  d USING (flux_id)
WHERE f.niveau_agregation = 'mensuel_par_type';

CREATE UNIQUE INDEX agg_origine_destination_mensuelle_pk ON gold.agg_origine_destination_mensuelle (temps_id, flux_id);
CREATE INDEX agg_origine_destination_mensuelle_flux_idx ON gold.agg_origine_destination_mensuelle (flux_id, periode);
COMMENT ON MATERIALIZED VIEW gold.agg_origine_destination_mensuelle IS 'Trafic par origine/destination et par mois ; tonnes 1994-2013 et trains-km 2014-2018 estimés (voir *_qualite)';
