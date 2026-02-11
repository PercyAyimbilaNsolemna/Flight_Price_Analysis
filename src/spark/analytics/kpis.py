from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logging import get_logger

# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="kpis")




def kpi_average_fare_by_airline(df: DataFrame, batch_id: str) -> DataFrame:
    """
    Computes average total fare per airline.
    """

    logger.info("================== STARTING KPI IMPLEMENTATION ===================")

    logger.info("Computing KPI: Average Fare by Airline")

    return (
        df
        .filter(F.col("airline").isNotNull())
        .groupBy("airline")
        .agg(
            F.round(F.avg("total_fare_bdt"), 2).alias("avg_fare")
        )
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("record_date", F.current_date())
        .select("batch_id", "airline", "avg_fare", "record_date")
    )


def kpi_booking_count_by_airline(df: DataFrame, batch_id: str) -> DataFrame:
    """
    Computes booking count per airline.
    """

    logger.info("Computing KPI: Booking Count by Airline")

    return (
        df
        .filter(F.col("airline").isNotNull())
        .groupBy("airline")
        .agg(
            F.count("*").alias("booking_count")
        )
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("record_date", F.current_date())
        .select("batch_id", "airline", "booking_count", "record_date")
    )


def kpi_most_popular_routes(df: DataFrame, batch_id: str) -> DataFrame:
    """
    Identifies most popular source-destination routes.
    """

    logger.info("Computing KPI: Most Popular Routes")

    return (
        df
        .filter(
            F.col("source_name").isNotNull() &
            F.col("destination_name").isNotNull()
        )
        .groupBy("source_name", "destination_name")
        .agg(
            F.count("*").alias("booking_count")
        )
        .withColumnRenamed("source_name", "source_city")
        .withColumnRenamed("destination_name", "destination_city")
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("record_date", F.current_date())
        .select(
            "batch_id",
            "source_city",
            "destination_city",
            "booking_count",
            "record_date"
        )
    )


def kpi_seasonal_fare_variation(df: DataFrame, batch_id: str) -> DataFrame:
    """
    Compares average fare between peak and off-peak seasons.
    """

    logger.info("Computing KPI: Seasonal Fare Variation")

    return (
        df
        .filter(F.col("seasonality").isNotNull())
        .groupBy("seasonality")
        .agg(
            F.round(F.avg("total_fare_bdt"), 2).alias("avg_fare")
        )
        .withColumnRenamed("seasonality", "season")
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("record_date", F.current_date())
        .select("batch_id", "season", "avg_fare", "record_date")
    )



def transform_price_data(df):
    """
    Transforms validated staging data into analytics-ready schema.
    """

    transformed_df = (
        df
        .select(
            F.col("batch_id"),
            F.col("airline"),
            F.col("source_code"),
            F.col("destination_code"),
            F.col("base_fare_bdt").alias("base_fare"),
            F.col("tax_surcharge_bdt").alias("tax_surcharge"),
            F.col("total_fare_bdt").alias("total_fare"),
            F.to_date("departure_datetime").alias("travel_date"),
            F.col("travel_class"),
            F.col("seasonality").alias("season"),
            F.when(F.col("seasonality") == "Peak", True)
             .otherwise(False)
             .alias("is_peak_season"),
            F.col("days_before_departure"),
            F.col("load_timestamp")
        )
    )

    return transformed_df

