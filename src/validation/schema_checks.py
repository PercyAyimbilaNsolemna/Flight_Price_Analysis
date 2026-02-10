from sqlalchemy import text

from src.utils.db import get_mysql_engine
from src.utils.logging import get_logger

# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------
logger = get_logger(name="schema-hecks")



# -------------------------------------------------------------------
# Run schema checks
# -------------------------------------------------------------------
def run_schema_checks():
    """
    Runs schema and data quality checks on MySQL staging table.
    """
    engine = get_mysql_engine()

    with engine.connect() as conn:
        _check_table_exists(conn)
        _check_required_columns(conn)
        _check_unique_checksum(conn)

    logger.info("All schema checks passed successfully")


# -------------------------------------------------------------------
# Checks table exist
# -------------------------------------------------------------------
def _check_table_exists(conn):
    query = """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = 'flight_price_staging'
    """
    result = conn.execute(text(query)).scalar()

    if result != 1:
        raise ValueError("Staging table flight_price_staging does not exist")

    logger.info("Table existence check passed")

REQUIRED_COLUMNS = {
    "batch_id",
    "ingestion_date",
    "row_checksum",
    "airline",
    "source_code",
    "destination_code",
    "departure_datetime",
    "total_fare_bdt",
}

# -------------------------------------------------------------------
# Checks required columns
# -------------------------------------------------------------------
def _check_required_columns(conn):
    query = """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
          AND table_name = 'flight_price_staging'
    """
    columns = {
        row[0] for row in conn.execute(text(query)).fetchall()
    }

    missing = REQUIRED_COLUMNS - columns
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    logger.info("Required columns check passed")


# -------------------------------------------------------------------
# Check unique checksum
# -------------------------------------------------------------------
def _check_unique_checksum(conn):
    query = """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT row_checksum) AS unique_rows
        FROM flight_price_staging
    """
    total, unique = conn.execute(text(query)).fetchone()

    if total != unique:
        raise ValueError(
            f"Duplicate row_checksum detected: {total - unique} duplicates"
        )

    logger.info("Row checksum uniqueness check passed")


