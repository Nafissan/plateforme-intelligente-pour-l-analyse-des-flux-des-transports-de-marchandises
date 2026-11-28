-- Indicateurs qualité de synthèse, une colonne par étape, pour chaque exécution.
CREATE OR REPLACE VIEW meta.v_dq_avant_apres AS
SELECT
    run_id,
    dimension,
    metric,
    column_name                                                       AS mesure,
    MAX(value) FILTER (WHERE stage = 'source')                        AS source,
    MAX(value) FILTER (WHERE stage = 'bronze')                        AS bronze,
    MAX(value) FILTER (WHERE stage = 'silver_transform')              AS silver_transform,
    MAX(value) FILTER (WHERE stage = 'silver_valeurs_manquantes')     AS silver_valeurs_manquantes,
    MAX(value) FILTER (WHERE stage = 'gold')                          AS gold
FROM meta.dq_metrics
WHERE table_name IN ('__toutes_tables__', 'csv', 'bronze')
GROUP BY run_id, dimension, metric, column_name;
