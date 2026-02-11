from pyspark.sql import SparkSession

from src.utils.logging import get_logger


# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="spark-session")


def get_spark_session(app_name: str = "flight_kpi_pipeline") -> SparkSession:


    logger.info("================== STARTING SPARK SESSION =================")
    
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", "/opt/spark/jars/mysql-connector-j-8.3.0.jar,/opt/spark/jars/postgresql.jar")
        .getOrCreate()
    )

def assert_postgres_driver(spark):
    try:
        spark._jvm.Class.forName("org.postgresql.Driver")
        logger.info("PostgreSQL JDBC driver found on Spark classpath")
    except Exception:
        raise RuntimeError(
            "PostgreSQL JDBC driver not found on Spark classpath"
        )