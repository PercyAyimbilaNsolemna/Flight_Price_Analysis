# ============================================================
# KPI LOADING TASKS (POSTGRES)
# ============================================================

from src.utils.logging import get_logger
from src.spark.spark_session import get_spark_session

from src.spark.loaders.loaders import (
    load_avg_fare_by_airline,
    load_booking_count_by_airline,
    load_popular_routes,
    load_seasonal_fare_stats,
    load_flight_prices,
)

logger = get_logger(name="KPI-Loading")

KPI_OUTPUT_PATH = "/opt/airflow/data/kpis"


# ============================================================
# LOAD — Average Fare
# ============================================================

def load_avg_fare_task():
    logger.info("===== Loading Average Fare KPI STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = spark.read.parquet(f"{KPI_OUTPUT_PATH}/avg_fare")

        logger.info("Loading Average Fare KPI into PostgreSQL")
        load_avg_fare_by_airline(df)

        logger.info("Average Fare KPI loaded successfully")

    except Exception:
        logger.exception("Loading Average Fare KPI failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# LOAD — Booking Count
# ============================================================

def load_booking_count_task():
    logger.info("===== Loading Booking Count KPI STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = spark.read.parquet(f"{KPI_OUTPUT_PATH}/booking_count")

        logger.info("Loading Booking Count KPI into PostgreSQL")
        load_booking_count_by_airline(df)

        logger.info("Booking Count KPI loaded successfully")

    except Exception:
        logger.exception("Loading Booking Count KPI failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# LOAD — Popular Routes
# ============================================================

def load_popular_routes_task():
    logger.info("===== Loading Popular Routes KPI STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = spark.read.parquet(f"{KPI_OUTPUT_PATH}/popular_routes")

        logger.info("Loading Popular Routes KPI into PostgreSQL")
        load_popular_routes(df)

        logger.info("Popular Routes KPI loaded successfully")

    except Exception:
        logger.exception("Loading Popular Routes KPI failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# LOAD — Seasonal Fare
# ============================================================

def load_seasonal_fare_task():
    logger.info("===== Loading Seasonal Fare KPI STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = spark.read.parquet(f"{KPI_OUTPUT_PATH}/seasonal_fare")

        logger.info("Loading Seasonal Fare KPI into PostgreSQL")
        load_seasonal_fare_stats(df)

        logger.info("Seasonal Fare KPI loaded successfully")

    except Exception:
        logger.exception("Loading Seasonal Fare KPI failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# LOAD — Price Data
# ============================================================

def load_price_data():
    logger.info("===== Loading Seasonal Fare KPI STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = spark.read.parquet(f"{KPI_OUTPUT_PATH}/price_data")

        logger.info("Loading Price Data KPI into PostgreSQL")
        load_flight_prices(df)

        logger.info("Price Data loaded successfully")

    except Exception:
        logger.exception("Loading Price Data KPI failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")
