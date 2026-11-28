#!/bin/sh
# Exécuté UNE SEULE FOIS, à la première création du volume PostgreSQL.
# Crée trois bases : Airflow (métadonnées), vos données, et une base de test.
# Pour rejouer ce script : docker compose down -v (supprime les données !).
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<EOSQL
CREATE USER ${AIRFLOW_DB_USER} WITH PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE DATABASE ${AIRFLOW_DB_NAME} OWNER ${AIRFLOW_DB_USER};

CREATE USER ${DATA_DB_USER} WITH PASSWORD '${DATA_DB_PASSWORD}';
CREATE DATABASE ${DATA_DB_NAME} OWNER ${DATA_DB_USER};

-- base séparée pour les tests d'intégration (le schéma gold y est recréé à chaque test)
CREATE DATABASE ${DATA_DB_NAME}_test OWNER ${DATA_DB_USER};
EOSQL
