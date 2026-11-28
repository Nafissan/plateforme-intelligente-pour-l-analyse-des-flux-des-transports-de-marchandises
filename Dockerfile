# Image Airflow personnalisée : version de base + dépendances du projet.
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

# Les ARG doivent être redéclarés après FROM pour être utilisables ici.
ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

COPY requirements.txt /requirements.txt

# Le fichier de contraintes officiel fige les versions compatibles avec Airflow
# (c'est ce qui rend le build reproductible sur n'importe quelle machine).
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
