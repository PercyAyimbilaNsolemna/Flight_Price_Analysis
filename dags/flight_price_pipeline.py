"""
Flight Price End-to-End Data Pipeline DAG
-----------------------------------------

Pipeline Stages:

1. Bootstrap MySQL staging tables
2. Ingest CSV data into MySQL
3. Run schema validation checks
4. Bootstrap PostgreSQL analytics tables
5. Transform + validate curated dataset (Spark)
6. Compute KPIs (parallel execution)
7. Load KPIs into PostgreSQL (independent loads)

Design Principles:
- Decoupled tasks
- Fault isolation
- Parallel KPI execution
- Clear observability in Airflow UI
"""

# ============================================================
# IMPORTS
# ============================================================

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.task_group import TaskGroup

# ------------------------------------------------------------
# Ingestion + Validation
# ------------------------------------------------------------
from src.ingestion.csv_reader import ingest_csv
from src.validation.schema_checks import run_schema_checks

# ------------------------------------------------------------
# Transformation (ONLY transform + validate now)
# ------------------------------------------------------------
from src.spark.transformation_step.run_transformation import (
    transformation_and_validate,
)

# ------------------------------------------------------------
# KPI COMPUTATION TASKS
# ------------------------------------------------------------
from src.spark.analytics.kpi_tasks import (
    compute_avg_fare,
    compute_booking_count,
    compute_popular_routes,
    compute_seasonal_fare,
    compute_price_data
)

# ------------------------------------------------------------
# KPI LOADING TASKS
# ------------------------------------------------------------
from src.spark.loaders.kpi_load_tasks import (
    load_avg_fare_task,
    load_booking_count_task,
    load_popular_routes_task,
    load_seasonal_fare_task,
    load_price_data
)

# ============================================================
# DEFAULT DAG CONFIGURATION
# ============================================================

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    # "retries": 1,
    # "retry_delay": timedelta(minutes=2),
}

# ============================================================
# DAG DEFINITION
# ============================================================

with DAG(
    dag_id="flight_price_ingestion_dag",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@once",
    catchup=False,
    template_searchpath="/opt/airflow/sql",
    tags=[
        "bootstrap",
        "ingestion",
        "schema_validation",
        "spark_transformation",
        "analytics_kpis",
    ],
) as dag:

    # ==========================================================
    # START
    # ==========================================================
    start = EmptyOperator(task_id="start")

    # ==========================================================
    # MYSQL BOOTSTRAP (MUST RUN FIRST)
    # ==========================================================
    create_mysql_staging = MySqlOperator(
        task_id="create_mysql_staging_table",
        mysql_conn_id="mysql_flight",
        sql="mysql/create_staging_tables.sql",
    )

    # ==========================================================
    # INGESTION
    # ==========================================================
    ingest = PythonOperator(
        task_id="ingest_csv_to_mysql",
        python_callable=ingest_csv,
    )

    # ==========================================================
    # SCHEMA VALIDATION
    # ==========================================================
    validate_schema_task = PythonOperator(
        task_id="run_schema_checks",
        python_callable=run_schema_checks,
    )

    # ==========================================================
    # POSTGRES BOOTSTRAP
    # (REQUIRED BEFORE KPI LOADING)
    # ==========================================================
    create_postgres_analytics = PostgresOperator(
        task_id="create_postgres_analytics_tables",
        postgres_conn_id="postgres_analytics",
        sql="postgres/create_analytics_tables.sql",
    )

    # ==========================================================
    # TRANSFORMATION + VALIDATION (SPARK)
    # Produces curated dataset used by all KPIs
    # ==========================================================
    transformation = PythonOperator(
        task_id="transform_and_validate",
        python_callable=transformation_and_validate,
    )

    # ==========================================================
    # KPI COMPUTATION TASK GROUP
    # All KPI calculations run in parallel
    # ==========================================================
    with TaskGroup(group_id="kpi_computation") as kpi_computation_group:

        kpi_avg_fare = PythonOperator(
            task_id="compute_avg_fare",
            python_callable=compute_avg_fare,
        )

        kpi_booking = PythonOperator(
            task_id="compute_booking_count",
            python_callable=compute_booking_count,
        )

        kpi_routes = PythonOperator(
            task_id="compute_popular_routes",
            python_callable=compute_popular_routes,
        )

        kpi_seasonal = PythonOperator(
            task_id="compute_seasonal_fare",
            python_callable=compute_seasonal_fare,
        )

        kpi_price = PythonOperator(
            task_id="compute_price_data",
            python_callable=compute_price_data,
        )

    # ==========================================================
    # KPI LOADING TASK GROUP
    # Each load depends ONLY on its KPI computation
    # ==========================================================
    with TaskGroup(group_id="kpi_loading") as kpi_loading_group:

        load_avg = PythonOperator(
            task_id="load_avg_fare",
            python_callable=load_avg_fare_task,
        )

        load_booking = PythonOperator(
            task_id="load_booking_count",
            python_callable=load_booking_count_task,
        )

        load_routes = PythonOperator(
            task_id="load_popular_routes",
            python_callable=load_popular_routes_task,
        )

        load_seasonal = PythonOperator(
            task_id="load_seasonal_fare",
            python_callable=load_seasonal_fare_task,
        )

        load_price = PythonOperator(
            task_id="load_price_data",
            python_callable=load_price_data
        )

    # ==========================================================
    # PAIRWISE KPI → LOAD DEPENDENCIES
    # (Fault isolation between KPIs)
    # ==========================================================
    kpi_avg_fare >> load_avg
    kpi_booking >> load_booking
    kpi_routes >> load_routes
    kpi_seasonal >> load_seasonal
    kpi_price >> load_price

    # ==========================================================
    # END
    # ==========================================================
    end = EmptyOperator(task_id="end")

    # ==========================================================
    # GLOBAL PIPELINE FLOW
    # ==========================================================
    (
        start
        >> create_mysql_staging
        >> ingest
        >> validate_schema_task
        >> create_postgres_analytics
        >> transformation
        >> kpi_computation_group
        >> kpi_loading_group
        >> end
    )
