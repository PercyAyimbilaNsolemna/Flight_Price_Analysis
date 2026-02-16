# ============================================================
# KPI COMPUTATION TASKS
# ============================================================

from src.utils.logging import get_logger
from src.spark.spark_session import get_spark_session

from src.spark.analytics.kpis import (
    kpi_average_fare_by_airline,
    kpi_booking_count_by_airline,
    kpi_most_popular_routes,
    kpi_seasonal_fare_variation,
    transform_price_data
)

# ------------------------------------------------------------
# Logging
# ------------------------------------------------------------

logger = get_logger(name="KPI-Computation")

CURATED_PATH = "/opt/airflow/data/transformed"
KPI_OUTPUT_PATH = "/opt/airflow/data/kpis"


# ============================================================
# HELPER
# ============================================================

def _read_curated_data(spark):
    """Read validated curated dataset used by all KPI tasks."""
    logger.info("Reading curated flight dataset")
    df = spark.read.parquet(CURATED_PATH)

    if df.isEmpty():
        raise ValueError("Curated dataset is empty. KPI computation aborted.")

    return df


# ============================================================
# KPI 1 — Average Fare by Airline
# ============================================================

def compute_avg_fare():
    logger.info("===== KPI: Average Fare by Airline STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = _read_curated_data(spark)

        batch_id = df.select("batch_id").first()[0]
        logger.info(f"Batch ID detected: {batch_id}")

        result = kpi_average_fare_by_airline(df, batch_id)

        output_path = f"{KPI_OUTPUT_PATH}/avg_fare"
        logger.info(f"Writing KPI output → {output_path}")

        result.write.mode("overwrite").parquet(output_path)

        logger.info("Average Fare KPI computed successfully")

    except Exception:
        logger.exception("Average Fare KPI computation failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# KPI 2 — Booking Count by Airline
# ============================================================

def compute_booking_count():
    logger.info("===== KPI: Booking Count by Airline STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = _read_curated_data(spark)
        batch_id = df.select("batch_id").first()[0]

        result = kpi_booking_count_by_airline(df, batch_id)

        output_path = f"{KPI_OUTPUT_PATH}/booking_count"
        logger.info(f"Writing KPI output → {output_path}")

        result.write.mode("overwrite").parquet(output_path)

        logger.info("Booking Count KPI computed successfully")

    except Exception:
        logger.exception("Booking Count KPI computation failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# KPI 3 — Most Popular Routes
# ============================================================

def compute_popular_routes():
    logger.info("===== KPI: Most Popular Routes STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = _read_curated_data(spark)
        batch_id = df.select("batch_id").first()[0]

        result = kpi_most_popular_routes(df, batch_id)

        output_path = f"{KPI_OUTPUT_PATH}/popular_routes"
        logger.info(f"Writing KPI output → {output_path}")

        result.write.mode("overwrite").parquet(output_path)

        logger.info("Popular Routes KPI computed successfully")

    except Exception:
        logger.exception("Popular Routes KPI computation failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# KPI 4 — Seasonal Fare Variation
# ============================================================

def compute_seasonal_fare():
    logger.info("===== KPI: Seasonal Fare Variation STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = _read_curated_data(spark)
        batch_id = df.select("batch_id").first()[0]

        result = kpi_seasonal_fare_variation(df, batch_id)

        output_path = f"{KPI_OUTPUT_PATH}/seasonal_fare"
        logger.info(f"Writing KPI output → {output_path}")

        result.write.mode("overwrite").parquet(output_path)

        logger.info("Seasonal Fare KPI computed successfully")

    except Exception:
        logger.exception("Seasonal Fare KPI computation failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


# ============================================================
# KPI 5 — Price Data
# ============================================================

def compute_price_data():
    logger.info("===== KPI: Price data STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        df = _read_curated_data(spark)

        result = transform_price_data(df)

        output_path = f"{KPI_OUTPUT_PATH}/price_data"
        logger.info(f"Writing KPI output → {output_path}")

        result.write.mode("overwrite").parquet(output_path)

        logger.info("Price Data KPI computed successfully")

    except Exception:
        logger.exception("Price KPI computation failed")
        raise

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")
