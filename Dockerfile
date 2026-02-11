FROM apache/airflow:2.8.1

USER root

# Install Java + tools
RUN apt-get update && apt-get install -y \
    openjdk-17-jdk \
    gcc \
    curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Create jars directory
RUN mkdir -p /opt/spark/jars

# Download MySQL JDBC driver
RUN curl -L \
  https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.3.0/mysql-connector-j-8.3.0.jar \
  -o /opt/spark/jars/mysql-connector-j-8.3.0.jar

  # Install PostgreSQL JDBC where Spark auto-loads it
RUN mkdir -p /opt/spark/jars && \
    curl -L -o /opt/spark/jars/postgresql.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.3.jar


USER airflow


# Python deps
RUN pip install --no-cache-dir \
    pandas \
    numpy \
    sqlalchemy \
    psycopg2-binary \
    mysql-connector-python \
    apache-airflow-providers-mysql \
    apache-airflow-providers-postgres \
    pyspark
