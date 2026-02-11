from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType,
    DecimalType, DateType, TimestampType
)

def get_flight_price_schema():
    return StructType([

        StructField("id", LongType(), nullable=False),

        StructField("batch_id", StringType(), nullable=False),
        StructField("ingestion_date", DateType(), nullable=False),
        StructField("row_checksum", StringType(), nullable=False),

        StructField("airline", StringType(), nullable=False),

        StructField("source_code", StringType(), nullable=False),
        StructField("source_name", StringType(), nullable=False),

        StructField("destination_code", StringType(), nullable=False),
        StructField("destination_name", StringType(), nullable=False),

        StructField("departure_datetime", TimestampType(), nullable=False),
        StructField("arrival_datetime", TimestampType(), nullable=False),

        StructField("duration_hours", DecimalType(5, 2), nullable=True),
        StructField("stopovers", StringType(), nullable=True),
        StructField("aircraft_type", StringType(), nullable=True),

        StructField("travel_class", StringType(), nullable=True),
        StructField("booking_source", StringType(), nullable=True),

        StructField("base_fare_bdt", DecimalType(10, 2), nullable=True),
        StructField("tax_surcharge_bdt", DecimalType(10, 2), nullable=True),
        StructField("total_fare_bdt", DecimalType(10, 2), nullable=True),

        StructField("seasonality", StringType(), nullable=True),
        StructField("days_before_departure", IntegerType(), nullable=True),

        StructField("load_timestamp", TimestampType(), nullable=True)
    ])
