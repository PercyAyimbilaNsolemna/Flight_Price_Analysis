from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta

from src.ingestion.csv_reader import ingest_csv
from src.validation.schema_checks import run_schema_checks
from src.spark.transformation_step.run_transformation import transformation_step
# from src.validation.business_rules import validate_business_rules
# from src.validation.quarantine import quarantine_records

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="flight_price_ingestion_dag",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["flight", "ingestion", "staging"],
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
        task_id="transformation",
        python_callable=transformation_step
    )

    # quarantine = PythonOperator(
    #     task_id="quarantine_bad_records",
    #     python_callable=quarantine_records
    # )

    end = EmptyOperator(task_id="end")

    # start >> transformation >> end
    start >> ingest >> validate_schema_task >> transformation >> end

    # start >> create_staging_tables >> ingest
    # ingest >> validate_schema_task >> validate_business_rules_task >> quarantine >> end
