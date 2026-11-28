-- Matières dangereuses par classe RID et par année, 2017-2025, et part du trafic total.
CREATE MATERIALIZED VIEW gold.agg_matieres_dangereuses AS
SELECT
    t.annee,
    r.rid_id, r.rid_code, r.rid_libelle,
    f.tonnes,
    f.tkm,
    ROUND(100.0 * f.tkm / NULLIF(tot.tkm, 0), 3)       AS part_tkm_total_pct,
    ROUND(100.0 * f.tonnes / NULLIF(tot.tonnes, 0), 3) AS part_tonnes_total_pct,
    ROUND(f.tkm::numeric / NULLIF(f.tonnes, 0), 1)     AS distance_moyenne_km
FROM gold.fait_transport f
JOIN gold.dim_temps t USING (temps_id)
JOIN gold.dim_matiere_dangereuse r USING (rid_id)
JOIN gold.fait_transport tot
  ON tot.temps_id = f.temps_id AND tot.niveau_agregation = 'total_annuel'
WHERE f.niveau_agregation = 'annuel_matieres_dangereuses';

CREATE UNIQUE INDEX agg_matieres_dangereuses_pk ON gold.agg_matieres_dangereuses (annee, rid_id);
COMMENT ON MATERIALIZED VIEW gold.agg_matieres_dangereuses IS 'Matières dangereuses par classe RID : volumes et part du trafic total';
