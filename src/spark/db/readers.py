from src.utils.logging import get_logger
from src.utils.db import get_mysql_engine
from urllib.parse import quote_plus
from src.spark.schema.read_schema import get_flight_price_schema


# -------------------------------------------------------------------
# Logging
# -------------------------------------------------------------------

logger = get_logger(name="mysql-reader")


def read_mysql_table(spark, table="flight_price_staging", conn_id: str = "mysql_staging"):
    """
    Reads a MySQL table into Spark using the existing SQLAlchemy engine.
    """
    engine = get_mysql_engine(conn_id)

    # Extract URL components from SQLAlchemy engine
    url_obj = engine.url
    user = quote_plus(url_obj.username)
    password = quote_plus(url_obj.password)
    host = url_obj.host
    port = url_obj.port or 3306
    database = url_obj.database

    # Construct JDBC URL
    jdbc_url = f"jdbc:mysql://{host}:{port}/{database}?allowLoadLocalInfile=true&useSSL=false&serverTimezone=UTC"

    logger.info(f"Reading MySQL table {table} via JDBC")

    return (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", user)
        .option("password", password)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("schema", get_flight_price_schema())
        .load()
    )

