"""
Runs the ETL load process for the Redshift data warehouse.

This script:
- Connects to the Redshift cluster using credentials from `dwh.cfg`
- Loads raw JSON data from S3 into staging tables using COPY
- Inserts transformed data into analytics (star schema) tables
- Prints validation row counts for basic sanity checks
"""

import configparser
import psycopg2
import logging
from sql_queries import copy_table_queries, insert_table_queries

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,   # INFO / DEBUG / ERROR
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def create_database_connection():
    """
    Creates and returns a connection to the Redshift database.

    Connection parameters are read from the `dwh.cfg` configuration file.
    Autocommit mode is enabled to support Redshift COPY and INSERT operations.

    Returns:
        psycopg2.connection: Active Redshift database connection.
    """
    config = configparser.ConfigParser()
    config.read("dwh.cfg")

    host = config.get("CLUSTER", "HOST")
    db   = config.get("CLUSTER", "DB_NAME")
    user = config.get("CLUSTER", "DB_USER")
    pwd  = config.get("CLUSTER", "DB_PASSWORD")
    port = config.get("CLUSTER", "DB_PORT")

    conn = psycopg2.connect(
        f"host={host} dbname={db} user={user} password={pwd} port={port}"
    )
    conn.set_session(autocommit=True)

    logger.info("Connected to Redshift")
    return conn


def load_staging_tables(cur):
    """
    Loads raw data from S3 into Redshift staging tables.

    Executes all COPY commands defined in `copy_table_queries`
    and logs progress for visibility.

    Args:
        cur (psycopg2.cursor): Active database cursor.
    """
    total = len(copy_table_queries)
    logger.info("Loading staging tables... (%d total)", total)

    for i, q in enumerate(copy_table_queries, start=1):
        logger.info("Running COPY %d/%d", i, total)
        cur.execute(q)

    logger.info("Finished loading staging tables")


def insert_tables(cur):
    """
    Inserts transformed data from staging tables into analytics tables.

    Executes all INSERT statements defined in `insert_table_queries`
    to populate dimension and fact tables.

    Args:
        cur (psycopg2.cursor): Active database cursor.
    """
    total = len(insert_table_queries)
    logger.info("Inserting into analytics tables... (%d total)", total)

    for i, q in enumerate(insert_table_queries, start=1):
        logger.info("Running INSERT %d/%d", i, total)
        cur.execute(q)

    logger.info("Finished inserting analytics tables")


def print_validation_counts(cur):
    """
    Logs row counts for key tables as a basic validation step.

    Helps verify that data was successfully loaded into staging
    and analytics tables.

    Args:
        cur (psycopg2.cursor): Active database cursor.
    """
    checks = {
        "staging_events": "SELECT COUNT(*) FROM staging_events;",
        "staging_songs":  "SELECT COUNT(*) FROM staging_songs;",
        "songplays":      "SELECT COUNT(*) FROM songplays;",
        "users":          "SELECT COUNT(*) FROM users;",
        "songs":          "SELECT COUNT(*) FROM songs;",
        "artists":        "SELECT COUNT(*) FROM artists;",
        "time":           "SELECT COUNT(*) FROM time;",
    }

    logger.info("Validation row counts:")
    for name, sql in checks.items():
        cur.execute(sql)
        count = cur.fetchone()[0]
        logger.info("%14s: %d", name, count)


def main():
    """
    Entry point for the ETL load process.

    Runs staging loads, analytics inserts, validation checks,
    and then closes the database connection.
    """
    conn = create_database_connection()
    cur = conn.cursor()

    load_staging_tables(cur)
    insert_tables(cur)
    print_validation_counts(cur)

    conn.close()
    logger.info("ETL completed successfully")


if __name__ == "__main__":
    main()
