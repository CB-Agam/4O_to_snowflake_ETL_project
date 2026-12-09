import logging

import pyodbc

from config.settings import settings

logger = logging.getLogger(__name__)


def connect_to_4d(use_claims_source=False):
    """Open a reusable connection to the 4D database using either DSN or direct driver settings."""
    missing = settings.missing_4d_settings()
    if missing:
        raise ValueError(f"Missing 4D environment variables: {', '.join(missing)}")

    query_timeout = settings.fourd_query_timeout_seconds
    if query_timeout < 0:
        raise ValueError("FOURD_QUERY_TIMEOUT_SECONDS cannot be negative")

    conn_str = settings.fourd_connection_string(use_claims_source=use_claims_source)
    source_name = "4D Claims Source" if use_claims_source else "4D database"
    logger.info("Attempting connection to %s", source_name)

    try:
        connection = pyodbc.connect(conn_str, timeout=30)
        connection.timeout = query_timeout
        if query_timeout == 0:
            logger.info("%s query timeout disabled", source_name)
        logger.info("%s connection successful", source_name)
        return connection
    except pyodbc.Error as exc:
        logger.exception("%s connection failed: %s", source_name, exc)
        raise
    except Exception:
        logger.exception("Unexpected error while connecting to %s", source_name)
        raise


def close_4d_connection(connection):
    if connection is not None:
        try:
            connection.close()
            logger.info("4D connection closed")
        except Exception:
            logger.exception("Error while closing 4D connection")
            raise
