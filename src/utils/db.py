# src/utils/db.py

import logging
from typing import Optional

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from airflow.hooks.base import BaseHook

from src.utils.logging import get_logger

# ---------------------------------------------------------
# LOGGER
# ---------------------------------------------------------
logger = get_logger(name="Setup database")


# ---------------------------------------------------------
# MYSQL CONNECTION
# ---------------------------------------------------------
def get_mysql_engine(conn_id: str = "mysql_staging") -> Engine:
    """
    Returns a SQLAlchemy engine for MySQL staging database.

    """

    try:
        conn = BaseHook.get_connection(conn_id)

        url = (
            f"mysql+mysqlconnector://{conn.login}:{conn.password}"
            f"@{conn.host}:{conn.port}/{conn.schema}"
        )

        logger.info("MySQL SQLAlchemy engine created successfully")

        return create_engine(
            url,
            pool_pre_ping=True,
            pool_recycle=1800,
            connect_args={
                "allow_local_infile": True
            }
        )
    
    except Exception as e:
        logger.error("Failed to create MySQL engine", exc_info=True)
        raise


# ---------------------------------------------------------
# POSTGRES CONNECTION 
# ---------------------------------------------------------
def get_postgres_engine(conn_id: str = "postgres_analytics") -> Engine:
    """
    Returns a SQLAlchemy engine for PostgreSQL analytics database.
    """
    conn = BaseHook.get_connection(conn_id)

    url = (
        f"postgresql+psycopg2://{conn.login}:{conn.password}"
        f"@{conn.host}:{conn.port}/{conn.schema}"
    )

    logger.info("Postgresql engine created successfully")

    return create_engine(
        url,
        pool_pre_ping=True,
        pool_recycle=1800
    )



# ---------------------------------------------------------
# CONNECTION TEST
# ---------------------------------------------------------
def test_mysql_connection() -> None:
    """
    Simple connectivity test for MySQL.
    """
    try:
        engine = get_mysql_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("MySQL connection test successful")
    except SQLAlchemyError:
        logger.error("MySQL connection test failed", exc_info=True)
        raise


# ---------------------------------------------------------
# QUERY EXECUTION HELPER
# ---------------------------------------------------------
def execute_query(query: str, params: Optional[dict] = None) -> None:
    """
    Executes a SQL query safely using SQLAlchemy.
    """
    engine = get_mysql_engine()

    try:
        with engine.begin() as conn:
            conn.execute(text(query), params or {})
        logger.info("Query executed successfully")

    except SQLAlchemyError:
        logger.error("Query execution failed", exc_info=True)
        raise


# ---------------------------------------------------------
# POSTGRES JDBC
# ---------------------------------------------------------
def get_postgres_jdbc():
    conn = BaseHook.get_connection("postgres_analytics")

    jdbc_url = (
        f"jdbc:postgresql://{conn.host}:{conn.port}/{conn.schema}"
    )

    properties = {
        "user": conn.login,
        "password": conn.password,
        "driver": "org.postgresql.Driver"
    }

    return jdbc_url, properties


def main():
    ...



if __name__ == "__main__":
    main()