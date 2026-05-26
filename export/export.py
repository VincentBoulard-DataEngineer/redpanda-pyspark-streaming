"""
Exports aggregation tables from PostgreSQL to CSV.
"""

import logging
import os
from datetime import datetime
from pathlib import Path
from urllib.parse import quote_plus
import pandas as pd
from dotenv import load_dotenv

# Load environment variables
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

# Configuration
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "tickets")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

LOG_DIR = os.getenv("LOG_DIR", "./logs")
EXPORT_DIR = os.getenv("EXPORT_DIR", "./exports")

# Logger
Path(LOG_DIR).mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(f"{LOG_DIR}/export.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger(__name__)


def ensure_export_dir():
    """
    Create export directory if it doesn't exist.
    """

    Path(EXPORT_DIR).mkdir(parents=True, exist_ok=True)
    logger.info("Export directory ensured at %s", EXPORT_DIR)


def get_connection() -> str:
    """
    Create SQLAlchemy connection string.

    :return: SQLAlchemy connection string
    :rtype: str
    """

    password = quote_plus(POSTGRES_PASSWORD)
    return f"postgresql+psycopg2://{POSTGRES_USER}:{password}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def export_table_to_csv(table_name: str, conn: str):
    """
    Export a single table to CSV.

    :param table_name: Name of the table to export
    :type table_name: str
    :param conn: SQLAlchemy connection string
    :type conn: str
    """

    try:
        df = pd.read_sql_query(f"SELECT * FROM {table_name}", conn)

        if df.empty:
            logger.warning("Table '%s' is empty, skipping export", table_name)
            return None

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        csv_filename = f"{table_name}_{timestamp}.csv"
        csv_path = os.path.join(EXPORT_DIR, csv_filename)

        df.to_csv(csv_path, index=False)

        logger.info("Exported '%s' to CSV: %s (%d rows)", table_name, csv_path, len(df))

        return csv_path

    except (pd.errors.DatabaseError, OSError) as e:
        logger.error("Failed to export table '%s': %s", table_name, e)
        return None


def export_all():
    """
    Export all tables from PostgreSQL to CSV.<br>
    Tables: tickets_by_type, tickets_by_priority
    """

    ensure_export_dir()

    try:
        conn_string = get_connection()
        logger.info("Connected to PostgreSQL at %s:%s", POSTGRES_HOST, POSTGRES_PORT)

        tables = ["tickets_by_type", "tickets_by_priority"]
        exported_files = []

        for table in tables:
            logger.info("Exporting table: %s", table)
            csv_path = export_table_to_csv(table, conn_string)
            if csv_path:
                exported_files.append(csv_path)

        logger.info("All exports completed.")

    except Exception as e:
        logger.error("Export failed: %s", e)
        raise


def main():
    """
    Entry point.
    """
    export_all()


if __name__ == "__main__":
    main()
