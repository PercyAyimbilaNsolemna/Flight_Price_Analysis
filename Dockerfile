FROM apache/airflow:2.8.1

USER root

RUN apt-get update && apt-get install -y \
    gcc \
    && apt-get clean

USER airflow

# Install Airflow providers + Python libs
RUN pip install --no-cache-dir \
    pandas \
    numpy \
    sqlalchemy \
    psycopg2-binary \
    mysql-connector-python \
    apache-airflow-providers-mysql \
    apache-airflow-providers-postgres
