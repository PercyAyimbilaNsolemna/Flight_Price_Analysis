from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta

from src.ingestion.csv_reader import ingest_csv
from src.validation.schema_checks import run_schema_checks
from src.spark.transformation_step.run_transformation import transformation_step


default_args = {
    "owner": "airflow",
    "depends_on_past": False
    # "retries": 2,
    # "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="flight_price_ingestion_dag",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@once",
    catchup=False,
    tags=["ingestion", "schema_validation", "transformation_and_loading"],
) as dag:

    start = EmptyOperator(task_id="start")

    ingest = PythonOperator(
        task_id="ingest_csv_to_mysql",
        python_callable=ingest_csv
    )

    validate_schema_task = PythonOperator(
        task_id="run_schema_checks",
        python_callable=run_schema_checks
    )

    transformation = PythonOperator(
        task_id="transformation_and_loading",
        python_callable=transformation_step
    )

    end = EmptyOperator(task_id="end")

   
    start >> ingest >> validate_schema_task >> transformation >> end

    
