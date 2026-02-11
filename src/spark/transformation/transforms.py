from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from src.utils.logging import get_logger

# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="data-transformation")




def transform_flight_data(df: DataFrame) -> DataFrame:
    """
    Applies business transformations to validated flight data.
    Returns enriched Spark DataFrame.
    """

    logger.info("================== STARTING DATA TRANSFORMATION ===================")

    logger.info("Starting data transformation step")

    # --------------------------------------------------
    # 1. Normalize categorical columns
    # --------------------------------------------------
    logger.info("Normalizing categorical columns")

    df = (
        df
        .withColumn("airline", F.lower(F.trim(F.col("airline"))))
        .withColumn("source_code", F.lower(F.trim(F.col("source_code"))))
        .withColumn("destination_code", F.lower(F.trim(F.col("destination_code"))))
        .withColumn("booking_source", F.lower(F.trim(F.col("booking_source"))))
    )

    # --------------------------------------------------
    # 2. Cast numeric columns
    # --------------------------------------------------
    logger.info("Casting numeric columns")

    df = (
        df
        .withColumn("base_fare_bdt", F.col("base_fare_bdt").cast("double"))
        .withColumn("tax_surcharge_bdt", F.col("tax_surcharge_bdt").cast("double"))
        .withColumn("total_fare_bdt", F.col("total_fare_bdt").cast("double"))
    )

    # --------------------------------------------------
    # 3. Recalculate total_fare if missing or incorrect
    # --------------------------------------------------
    logger.info("Ensuring total_fare correctness")

    df = df.withColumn(
        "total_fare",
        F.when(
            F.col("total_fare_bdt").isNull() |
            (F.col("total_fare_bdt") != F.col("base_fare_bdt") + F.col("tax_surcharge_bdt")),
            F.col("base_fare_bdt") + F.col("tax_surcharge_bdt")
        ).otherwise(F.col("total_fare_bdt"))
    )

    # --------------------------------------------------
    # 4. Season classification
    # --------------------------------------------------
    logger.info("Applying season classification")

    df = df.withColumn(
        "season_type",
        F.when(
            F.month("departure_datetime").isin([12, 1]) |
            F.month("departure_datetime").isin([4, 5]),  # Eid (approx)
            F.lit("peak")
        ).otherwise(F.lit("off_peak"))
    )

    logger.info("Data transformation completed successfully")

    return df
