-- Période : trafic national par année, 1980-2025, et indicateurs dérivés.
-- Source : niveau total_annuel. Base 100 de l'indice : 2019, dernière année avant la baisse de 2020.
CREATE MATERIALIZED VIEW gold.agg_periode_annuelle AS
WITH annuel AS (
    SELECT t.annee, f.tonnes, f.tkm, f.trainskm, f.tonnes_qualite, f.tkm_qualite, f.trainskm_qualite
    FROM gold.fait_transport f
    JOIN gold.dim_temps t USING (temps_id)
    WHERE f.niveau_agregation = 'total_annuel'
),
base AS (SELECT tkm AS tkm_base FROM annuel WHERE annee = 2019)
SELECT
    a.annee,
    a.tonnes,
    a.tkm,
    a.trainskm,
    ROUND(a.tkm::numeric / NULLIF(a.tonnes, 0), 1)                         AS distance_moyenne_km,
    ROUND(a.tkm::numeric / NULLIF(a.trainskm, 0), 1)                       AS charge_moyenne_t_par_train,
    ROUND(100.0 * a.tkm / NULLIF(b.tkm_base, 0), 1)                        AS indice_tkm_base100_2019,
    -- variation calculée seulement entre deux années consécutives
    CASE WHEN LAG(a.annee) OVER w = a.annee - 1 THEN
        ROUND(100.0 * (a.tkm - LAG(a.tkm) OVER w) / NULLIF(LAG(a.tkm) OVER w, 0), 2) END AS variation_tkm_pct,
    CASE WHEN LAG(a.annee) OVER w = a.annee - 1 THEN
        ROUND(100.0 * (a.tonnes - LAG(a.tonnes) OVER w) / NULLIF(LAG(a.tonnes) OVER w, 0), 2) END AS variation_tonnes_pct,
    a.tonnes_qualite,
    a.tkm_qualite,
    a.trainskm_qualite
FROM annuel a
LEFT JOIN base b ON true
WINDOW w AS (ORDER BY a.annee);

CREATE UNIQUE INDEX agg_periode_annuelle_pk ON gold.agg_periode_annuelle (annee);
COMMENT ON MATERIALIZED VIEW gold.agg_periode_annuelle IS 'Trafic ferroviaire national par année et indicateurs (distance moyenne, charge par train, indice, variation)';
