from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logging import get_logger

# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="kpis")

logger.info("================== STARTING KPI IMPLEMENTATION ===================")


def kpi_average_fare_by_airline(df: DataFrame) -> DataFrame:
    """
    Computes average total fare per airline.
    """

    logger.info("Computing KPI: Average Fare by Airline")

    return (
        df
        .groupBy("airline")
        .agg(
            F.round(F.avg("total_fare_bdt"), 2).alias("avg_total_fare"),
            F.count("*").alias("booking_count")
        )
        .orderBy(F.desc("avg_total_fare"))
    )


def kpi_booking_count_by_airline(df: DataFrame) -> DataFrame:
    """
    Computes booking count per airline.
    """

    logger.info("Computing KPI: Booking Count by Airline")

    return (
        df
        .groupBy("airline")
        .agg(F.count("*").alias("total_bookings"))
        .orderBy(F.desc("total_bookings"))
    )


def kpi_most_popular_routes(df: DataFrame) -> DataFrame:
    """
    Identifies most popular source-destination routes.
    """

    logger.info("Computing KPI: Most Popular Routes")

    return (
        df
        .groupBy("source_code", "destination_code")
        .agg(F.count("*").alias("booking_count"))
        .orderBy(F.desc("booking_count"))
    )


def kpi_seasonal_fare_variation(df: DataFrame) -> DataFrame:
    """
    Compares average fare between peak and off-peak seasons.
    """

    logger.info("Computing KPI: Seasonal Fare Variation")

    return (
        df
        .groupBy("seasonality")
        .agg(
            F.round(F.avg("total_fare_bdt"), 2).alias("avg_total_fare"),
            F.count("*").alias("booking_count")
        )
        .orderBy("seasonality")
    )
