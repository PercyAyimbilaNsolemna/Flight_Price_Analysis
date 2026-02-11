from pyspark.sql import functions as F

REQUIRED_COLUMNS = [
    "airline",
    "source_code",
    "destination_code",
    "base_fare_bdt",
    "tax_surcharge_bdt",
    "total_fare_bdt"
]


def add_validation_flags(df):
    return (
        df
        .withColumn(
            "has_nulls",
            (F.col("airline").isNull()) |
            (F.col("source_code").isNull()) |
            (F.col("destination_code").isNull()) |
            (F.col("base_fare_bdt").isNull()) |
            (F.col("tax_surcharge_bdt").isNull())
        )
        .withColumn(
            "type_error",
            (F.col("base_fare_bdt") < 0) |
            (F.col("tax_surcharge_bdt") < 0)
        )
        .withColumn(
            "business_violation",
            (F.col("source_code") == F.col("destination_code")) |
            (F.trim(F.col("airline")) == "")
        )
    )
