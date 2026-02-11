from src.utils.logging import get_logger
from src.spark.spark_session import get_spark_session
from src.spark.db.readers import read_mysql_table
from src.spark.validation.validation import run_validation_pipeline
from src.spark.transformation.transforms import transform_flight_data
from src.spark.analytics.kpis import kpi_average_fare_by_airline, kpi_most_popular_routes, kpi_booking_count_by_airline, kpi_seasonal_fare_variation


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
        avg_fare_df = kpi_average_fare_by_airline(valid_data)
        booking_df = kpi_booking_count_by_airline(valid_data)
        routes_df = kpi_most_popular_routes(valid_data)
        seasonal_df = kpi_seasonal_fare_variation(valid_data)

        logger.info("Transformation step completed successfully")

        # return {
        #     "avg_fare": avg_fare_df,
        #     "booking": booking_df,
        #     "routes": routes_df,
        #     "seasonal": seasonal_df
        # }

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