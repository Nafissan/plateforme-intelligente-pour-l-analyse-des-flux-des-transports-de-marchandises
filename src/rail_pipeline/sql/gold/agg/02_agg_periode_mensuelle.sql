-- Période : trafic national par mois, 1994-2025 (somme des types de trafic du niveau mensuel).
-- Une mesure n'est sommée que si elle est connue pour tous les types de trafic du mois : sinon NULL,
-- jamais une somme partielle. Les colonnes *_estimees signalent les mois contenant des valeurs estimées.
CREATE MATERIALIZED VIEW gold.agg_periode_mensuelle AS
WITH nb_flux AS (
    SELECT COUNT(*) AS n FROM gold.dim_flux WHERE NOT est_membre_tous
),
mois AS (
    SELECT t.temps_id, t.annee, t.semestre, t.trimestre, t.mois, t.mois_libelle, t.date_debut AS periode,
           COUNT(*)                                  AS nb_flux_publies,
           SUM(f.tonnes)   AS tonnes,   COUNT(f.tonnes)   AS n_tonnes,
           SUM(f.tkm)      AS tkm,      COUNT(f.tkm)      AS n_tkm,
           SUM(f.trainskm) AS trainskm, COUNT(f.trainskm) AS n_trainskm,
           BOOL_OR(f.tonnes_qualite = 'estimee')     AS tonnes_estimees,
           BOOL_OR(f.trainskm_qualite = 'estimee')   AS trainskm_estimes
    FROM gold.fait_transport f
    JOIN gold.dim_temps t USING (temps_id)
    WHERE f.niveau_agregation = 'mensuel_par_type'
    GROUP BY t.temps_id, t.annee, t.semestre, t.trimestre, t.mois, t.mois_libelle, t.date_debut
),
complet AS (
    SELECT m.*,
           CASE WHEN m.n_tonnes   = nf.n THEN m.tonnes   END AS tonnes_total,
           CASE WHEN m.n_tkm      = nf.n THEN m.tkm      END AS tkm_total,
           CASE WHEN m.n_trainskm = nf.n THEN m.trainskm END AS trainskm_total
    FROM mois m CROSS JOIN nb_flux nf
)
SELECT
    temps_id,
    periode,
    annee,
    semestre,
    trimestre,
    mois,
    mois_libelle,
    tonnes_total   AS tonnes,
    tkm_total      AS tkm,
    trainskm_total AS trainskm,
    tonnes_estimees,
    trainskm_estimes,
    ROUND(tkm_total::numeric / NULLIF(tonnes_total, 0), 1)                AS distance_moyenne_km,
    -- 100 = mois moyen de l'année ; > 100 : mois plus chargé que la moyenne
    ROUND(100.0 * tkm_total / NULLIF(AVG(tkm_total) OVER (PARTITION BY annee), 0), 1) AS indice_saisonnier_tkm,
    -- glissement annuel : même mois de l'année précédente
    CASE WHEN LAG(annee) OVER (PARTITION BY mois ORDER BY annee) = annee - 1 THEN
        ROUND(100.0 * (tkm_total - LAG(tkm_total) OVER (PARTITION BY mois ORDER BY annee))
              / NULLIF(LAG(tkm_total) OVER (PARTITION BY mois ORDER BY annee), 0), 2) END AS glissement_annuel_tkm_pct
FROM complet;

CREATE UNIQUE INDEX agg_periode_mensuelle_pk ON gold.agg_periode_mensuelle (temps_id);
CREATE INDEX agg_periode_mensuelle_annee_idx ON gold.agg_periode_mensuelle (annee, mois);
COMMENT ON MATERIALIZED VIEW gold.agg_periode_mensuelle IS 'Trafic national par mois, saisonnalité et glissement annuel ; tonnes 1994-2013 estimées (voir tonnes_estimees)';
