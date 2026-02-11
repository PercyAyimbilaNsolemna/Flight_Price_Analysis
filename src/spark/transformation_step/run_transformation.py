from src.utils.logging import get_logger
from src.spark.spark_session import get_spark_session
from src.spark.db.readers import read_mysql_table
from src.spark.validation.validation import run_validation_pipeline
from src.spark.transformation.transforms import transform_flight_data
from src.spark.analytics.kpis import kpi_average_fare_by_airline, kpi_most_popular_routes, kpi_booking_count_by_airline, kpi_seasonal_fare_variation, transform_price_data
from src.spark.loaders.loaders import load_avg_fare_by_airline, load_booking_count_by_airline, load_popular_routes, load_seasonal_fare_stats, load_flight_prices
from src.spark.spark_session import assert_postgres_driver


# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="Transformation")


def transformation_step():
    logger.info("===== TRANSFORMATION STEP STARTED =====")

    spark = None
    try:
        spark = get_spark_session()

        logger.info("Reading staging data from MySQL")
        flight_data = read_mysql_table(spark=spark)

        if flight_data.rdd.isEmpty():
            raise ValueError("Staging table is empty. Aborting transformation.")

        logger.info("Transforming data")
        transformed_data = transform_flight_data(flight_data)

        logger.info("Running validation pipeline")
        valid_data = run_validation_pipeline(df=transformed_data)

        logger.info(f"Valid records: {valid_data.count()}")

        logger.info("Computing KPIs")
        batch_id = transformed_data.select("batch_id").first()[0]
        avg_fare_df = kpi_average_fare_by_airline(valid_data, batch_id)
        booking_df = kpi_booking_count_by_airline(valid_data, batch_id)
        routes_df = kpi_most_popular_routes(valid_data, batch_id)
        seasonal_df = kpi_seasonal_fare_variation(valid_data, batch_id)

        transformed_price_data = transform_price_data(valid_data)

        logger.info("Transformation step completed successfully")


        load_avg_fare_by_airline(avg_fare_df, batch_id)
        load_booking_count_by_airline(booking_df, batch_id)
        load_popular_routes(routes_df, batch_id)
        load_seasonal_fare_stats(seasonal_df, batch_id)
        load_flight_prices(transformed_price_data, batch_id)

    except Exception:
        logger.exception("Transformation step failed")
        raise  # Let Airflow handle retries

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


    

def main():
    ...


if __name__ == "__main__":
    main()