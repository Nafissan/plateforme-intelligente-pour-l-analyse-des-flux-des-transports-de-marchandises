# Image Airflow personnalisée : version de base + dépendances du projet.
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# Les ARG doivent être redéclarés après FROM pour être utilisables ici.
ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

COPY requirements.txt /requirements.txt
COPY requirements-dbt.txt /requirements-dbt.txt

# Le fichier de contraintes officiel fige les versions compatibles avec Airflow
# (c'est ce qui rend le build reproductible sur n'importe quelle machine).
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# dbt dans son propre environnement virtuel (versions figées dans requirements-dbt.txt).
# Le pipeline l'appelle comme un programme : /opt/dbt_venv/bin/dbt (variable DBT_EXECUTABLE).
USER root
RUN mkdir -p /opt/dbt_venv && chown airflow: /opt/dbt_venv
USER airflow
RUN python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir -r /requirements-dbt.txt
