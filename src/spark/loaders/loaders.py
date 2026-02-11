# src/spark/loaders/postgres_loader.py

from sqlalchemy import text
from pyspark.sql import functions as F
from src.utils.logging import get_logger
from src.utils.db import get_postgres_engine
from src.utils.db import get_postgres_jdbc
from src.spark.db.writers import write_df_to_postgres

logger = get_logger(__name__)

def delete_batch(engine, table, batch_id):
    logger.info(f"Deleting existing records from {table} for batch_id={batch_id}")

    query = text(f"""
        DELETE FROM {table}
        WHERE batch_id = :batch_id
    """)

    with engine.begin() as conn:
        conn.execute(query, {"batch_id": batch_id})

def load_avg_fare_by_airline(df, batch_id):
    engine = get_postgres_engine()
    jdbc_url, props = get_postgres_jdbc()

    delete_batch(engine, "analytics.avg_fare_by_airline", batch_id)

    df_with_batch = df.withColumn("batch_id", F.lit(batch_id))

    write_df_to_postgres(
        df_with_batch,
        "analytics.avg_fare_by_airline",
        jdbc_url,
        props
    )

    logger.info("Loaded avg_fare_by_airline successfully")


def load_booking_count_by_airline(df, batch_id):
    engine = get_postgres_engine()
    jdbc_url, props = get_postgres_jdbc()

    delete_batch(engine, "analytics.booking_count_by_airline", batch_id)

    df_with_batch = df.withColumn("batch_id", F.lit(batch_id))

    write_df_to_postgres(
        df_with_batch,
        "analytics.booking_count_by_airline",
        jdbc_url,
        props
    )

    logger.info("Loaded booking_count_by_airline successfully")


def load_seasonal_fare_stats(df, batch_id):
    engine = get_postgres_engine()
    jdbc_url, props = get_postgres_jdbc()

    delete_batch(engine, "analytics.seasonal_fare_stats", batch_id)

    df_with_batch = df.withColumn("batch_id", F.lit(batch_id))

    write_df_to_postgres(
        df_with_batch,
        "analytics.seasonal_fare_stats",
        jdbc_url,
        props
    )

    logger.info("Loaded seasonal_fare_stats successfully")


def load_popular_routes(df, batch_id):
    engine = get_postgres_engine()
    jdbc_url, props = get_postgres_jdbc()

    delete_batch(engine, "analytics.popular_routes", batch_id)

    df_with_batch = df.withColumn("batch_id", F.lit(batch_id))

    write_df_to_postgres(
        df_with_batch,
        "analytics.popular_routes",
        jdbc_url,
        props
    )

    logger.info("Loaded popular_routes successfully")


def load_flight_prices(df, batch_id):
    engine = get_postgres_engine()
    jdbc_url, props = get_postgres_jdbc()

    delete_batch(engine, "analytics.flight_prices", batch_id)

    df_with_batch = df.withColumn("batch_id", F.lit(batch_id))

    write_df_to_postgres(
        df_with_batch,
        "analytics.flight_prices",
        jdbc_url,
        props
    )

    logger.info("Loaded flight_prices successfully")

