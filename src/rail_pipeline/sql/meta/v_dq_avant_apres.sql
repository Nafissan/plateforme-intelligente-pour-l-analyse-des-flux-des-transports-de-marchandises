-- Indicateurs qualité de synthèse par source, une colonne par étape, pour chaque exécution.
CREATE OR REPLACE VIEW meta.v_dq_avant_apres AS
SELECT
    run_id,
    substr(table_name, length('source:') + 1)                          AS source,
    dimension,
    metric,
    column_name                                                       AS mesure,
    MAX(value) FILTER (WHERE stage = 'source')                        AS source_csv,
    MAX(value) FILTER (WHERE stage = 'bronze')                        AS bronze,
    MAX(value) FILTER (WHERE stage = 'silver_transform')              AS silver_transform,
    MAX(value) FILTER (WHERE stage = 'silver_valeurs_manquantes')     AS silver_valeurs_manquantes
FROM meta.dq_metrics
WHERE table_name LIKE 'source:%'
GROUP BY run_id, table_name, dimension, metric, column_name;
