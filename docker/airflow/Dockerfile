# Image légère Membre 3 basée sur Apache Airflow 2.10.3 (multi-arch ARM64/AMD64).
# Ajoute uniquement :
#   1. Le binaire client CLI Docker (~15 Mo) pour orchestrer `docker exec cs-spark-master ...`
#      (nécessaire car Spark tourne en Python 3.8 vs Airflow en Python 3.11 ; aucun moteur Docker ni Spark installé ici).
#   2. Les providers Airflow officiels (OpenLineage, Postgres, Amazon S3/MinIO, Apache Spark).

FROM docker:27-cli AS docker-cli

FROM apache/airflow:2.10.3-python3.11

USER root
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
RUN chmod 755 /usr/local/bin/docker

USER airflow
ARG AIRFLOW_VERSION=2.10.3
ARG PYTHON_VERSION=3.11
ARG CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

RUN pip install --no-cache-dir \
    --constraint "${CONSTRAINT_URL}" \
    apache-airflow-providers-openlineage \
    apache-airflow-providers-postgres \
    apache-airflow-providers-amazon \
    apache-airflow-providers-apache-spark \
    openlineage-python
