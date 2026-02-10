from pyspark.sql import SparkSession

from src.utils.logging import get_logger


# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="spark-session")


def get_spark_session(app_name: str = "FlightPriceETL") -> SparkSession:


    logger.info("================== STARTING SPARK SESSION =================")

    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars", "/opt/spark/jars/mysql-connector-j-8.3.0.jar,/opt/spark/jars/postgresql-42.7.1.jar")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )