import hashlib
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from src.utils.db import get_mysql_engine
from src.utils.logging import get_logger

# -------------------------------------------------------------------
# Configuration
# -------------------------------------------------------------------

CSV_PATH = Path("/opt/airflow/data/raw_data/Flight_Price_Dataset_of_Bangladesh.csv")

TEMP_CSV_PATH = Path("/opt/airflow/data/tmp/flight_price_staging.csv")
TEMP_CSV_PATH.parent.mkdir(parents=True, exist_ok=True)


CSV_COLUMN_MAP = {
    "Airline": "airline",
    "Source": "source_code",
    "Source Name": "source_name",
    "Destination": "destination_code",
    "Destination Name": "destination_name",
    "Departure Date & Time": "departure_datetime",
    "Arrival Date & Time": "arrival_datetime",
    "Duration (hrs)": "duration_hours",
    "Stopovers": "stopovers",
    "Aircraft Type": "aircraft_type",
    "Class": "travel_class",
    "Booking Source": "booking_source",
    "Base Fare (BDT)": "base_fare_bdt",
    "Tax & Surcharge (BDT)": "tax_surcharge_bdt",
    "Total Fare (BDT)": "total_fare_bdt",
    "Seasonality": "seasonality",
    "Days Before Departure": "days_before_departure",
}


STAGING_TABLE = "flight_price_staging"


# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="ingest-csv-to-mysql")


# -------------------------------------------------------------------
# Helpers
# -------------------------------------------------------------------

def compute_row_checksum(row: pd.Series) -> str:
    """
    Compute deterministic checksum for idempotency.
    Uses only business-identifying fields.
    """
    checksum_fields = [
        str(row.get("airline")),
        str(row.get("source_code")),
        str(row.get("destination_code")),
        str(row.get("departure_datetime")),
        str(row.get("arrival_datetime")),
        str(row.get("base_fare_bdt")),
    ]
    raw_string = "|".join(checksum_fields)
    return hashlib.md5(raw_string.encode("utf-8")).hexdigest()


# -------------------------------------------------------------------
# Main Ingestion Function
# -------------------------------------------------------------------

def ingest_csv(**context):
    """
    Ingest CSV data into MySQL staging table with idempotency.
    """
    batch_id = context["run_id"]
    ingestion_date = context["ds"]

    logger.info("CSV Ingestion to MySQL Started Successfully")

    logger.info(
        {
            "event": "ingestion_started",
            "batch_id": batch_id,
            "ingestion_date": ingestion_date,
            "csv_path": str(CSV_PATH),
        }
    ) 

    if not CSV_PATH.exists():
        logger.error(f"CSV file not found at {CSV_PATH}")
        raise FileNotFoundError(f"CSV file not found at {CSV_PATH}")

    # Read CSV
    df = pd.read_csv(CSV_PATH)

    logger.info(
        {
            "event": "csv_loaded",
            "batch_id": batch_id,
            "rows_read": len(df),
            "columns": list(df.columns),
        }
    )

    logger.info("Renaming columns")
    # Rename columns to match staging schema
    df = df.rename(columns=CSV_COLUMN_MAP)

    logger.info("Extracting columns")
    # Keep only mapped columns
    df = df[list(CSV_COLUMN_MAP.values())]   

    logger.info("Parsing datetime")
    # Datetime parsing
    df["departure_datetime"] = pd.to_datetime(df["departure_datetime"])
    df["arrival_datetime"] = pd.to_datetime(df["arrival_datetime"])

    logger.info("Adding batch_id and ingestion date")
    # Add metadata columns
    df["batch_id"] = batch_id
    df["ingestion_date"] = ingestion_date

    logger.info("Computing row checksum")
    # Compute row checksums
    df["row_checksum"] = df.apply(compute_row_checksum, axis=1)

    logger.info("Dropping duplicate rows")
    #Drop duplicates
    df = (df.drop_duplicates(subset=["row_checksum"], keep="last"))

    #Saves the transformed data
    df.to_csv(
        TEMP_CSV_PATH,
        index=False,
        header=False,
        na_rep="\\N",
    )


    engine = get_mysql_engine()

    
    load_sql = f"""
    LOAD DATA LOCAL INFILE '{TEMP_CSV_PATH}'
    INTO TABLE {STAGING_TABLE}
    FIELDS TERMINATED BY ','
    ENCLOSED BY '"'
    LINES TERMINATED BY '\\n'
    (
        airline,
        source_code,
        source_name,
        destination_code,
        destination_name,
        departure_datetime,
        arrival_datetime,
        duration_hours,
        stopovers,
        aircraft_type,
        travel_class,
        booking_source,
        base_fare_bdt,
        tax_surcharge_bdt,
        total_fare_bdt,
        seasonality,
        days_before_departure,
        batch_id,
        ingestion_date,
        row_checksum
    )
    """

    logger.info("Ingesting data to mysql")
    with engine.begin() as conn:
        result = conn.execute(text(load_sql))
        logger.info(result)
        inserted_rows = result.rowcount

    logger.info(
        {
            "event": "ingestion_completed",
            "batch_id": batch_id,
            "rows_read": len(df),
            "rows_inserted": inserted_rows,
            "rows_ignored": len(df) - inserted_rows,
        }
    )
