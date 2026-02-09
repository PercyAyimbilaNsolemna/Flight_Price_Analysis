from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="schema_bootstrap_dag",
    default_args=default_args,
    description="Bootstrap schemas and tables for Flight Price Analytics platform",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["schema", "bootstrap", "infrastructure"],
    template_searchpath="/opt/airflow/sql",
) as dag:

    start = EmptyOperator(task_id="start")

    create_mysql_staging = MySqlOperator(
        task_id="create_mysql_staging_table",
        mysql_conn_id="mysql_flight",
        sql="mysql/create_staging_tables.sql",
    )

    create_postgres_analytics = PostgresOperator(
        task_id="create_postgres_analytics_tables",
        postgres_conn_id="postgres_analytics",
        sql="postgres/create_analytics_tables.sql",
    )

    end = EmptyOperator(task_id="end")

    start >> create_mysql_staging >> create_postgres_analytics >> end
