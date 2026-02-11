from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from src.spark.validation.rules import REQUIRED_COLUMNS, add_validation_flags
from src.utils.logging import get_logger


# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="data-validation")


def run_validation_pipeline(
    df: DataFrame,
    quarantine_path: str = "data/bad_records/file"
) -> DataFrame:
    """
    Runs full data validation workflow.
    - Validates schema
    - Flags bad records
    - Writes quarantine records to disk
    - Returns clean DataFrame
    """

    logger.info("================== STARTING DATA VALIDATION ===================")

    logger.info("Starting data validation pipeline")

    # --------------------------------------------------
    # 1. Schema validation
    # --------------------------------------------------
    logger.info("Validating required columns")
    missing_cols = set(REQUIRED_COLUMNS) - set(df.columns)
    if missing_cols:
        logger.error(f"Missing required columns: {missing_cols}")
        raise ValueError(f"Missing required columns: {missing_cols}")

    logger.info("Schema validation passed")

    # --------------------------------------------------
    # 2. Apply validation rules
    # --------------------------------------------------
    logger.info("Applying validation rules")
    df_flagged = add_validation_flags(df)

    total_records = df_flagged.count()
    logger.info(f"Total records received: {total_records}")

    # --------------------------------------------------
    # 3. Split valid vs quarantine
    # --------------------------------------------------
    quarantine_df = df_flagged.filter(
        (F.col("has_nulls")) |
        (F.col("type_error")) |
        (F.col("business_violation"))
    )

    valid_df = df_flagged.filter(
        (~F.col("has_nulls")) &
        (~F.col("type_error")) &
        (~F.col("business_violation"))
    )

    quarantine_count = quarantine_df.count()
    valid_count = valid_df.count()

    logger.info(f"Valid records: {valid_count}")
    logger.warning(f"Quarantined records: {quarantine_count}")

    # --------------------------------------------------
    # 4. Write quarantine records
    # --------------------------------------------------
    if quarantine_count > 0:
        logger.info(f"Writing quarantine records to {quarantine_path}")

        (
            quarantine_df
            .drop("has_nulls", "type_error", "business_violation")
            .write
            .mode("append")
            .parquet(quarantine_path)
        )

        logger.info("Quarantine records written successfully")
    else:
        logger.info("No quarantine records found")

    logger.info("Data validation pipeline completed successfully")

    return valid_df
