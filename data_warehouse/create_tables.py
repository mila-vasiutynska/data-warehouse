"""
Creates and resets Redshift database tables for the data warehouse.

This script:
- Reads Redshift connection details from `dwh.cfg`
- Establishes a database connection
- Drops existing tables
- Creates fresh tables using predefined SQL queries

Logging is used to provide visibility into progress and execution steps.
"""

import configparser
import psycopg2
import logging
from sql_queries import create_table_queries, drop_table_queries

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,   # INFO / DEBUG / ERROR
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def create_database_connection():
    """
    Creates and returns a connection to the Redshift database.

    Connection details are read from the `dwh.cfg` configuration file.
    Autocommit mode is enabled to allow DDL statements to execute
    without explicit transaction management.

    Returns:
        psycopg2.connection: An active Redshift database connection.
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


def create_database_url():
    """
    Builds and returns a SQLAlchemy-compatible DATABASE_URL string
    for connecting to the Redshift cluster using settings from `dwh.cfg`.

    Returns:
        str: PostgreSQL/Redshift connection URL.
    """
    import configparser

    config = configparser.ConfigParser()
    config.read("dwh.cfg")

    host = config.get("CLUSTER", "HOST")
    db   = config.get("CLUSTER", "DB_NAME")
    user = config.get("CLUSTER", "DB_USER")
    pwd  = config.get("CLUSTER", "DB_PASSWORD")
    port = config.get("CLUSTER", "DB_PORT")

    database_url = (
        f"postgresql://{user}:{pwd}@{host}:{port}/{db}"
    )

    print("DATABASE_URL:")
    print(database_url)

    return database_url


def drop_tables(cur):
    """
    Drops all tables defined in `drop_table_queries`.

    Executes each DROP TABLE statement sequentially and logs progress
    so it is clear which step is currently running.

    Args:
        cur (psycopg2.cursor): Active database cursor.
    """
    total = len(drop_table_queries)
    logger.info("Dropping tables... (%d total)", total)

    for i, q in enumerate(drop_table_queries, start=1):
        logger.info("Dropping table %d/%d", i, total)
        cur.execute(q)

    logger.info("Finished dropping tables")


def create_tables(cur):
    """
    Creates all tables defined in `create_table_queries`.

    Tables are created sequentially, with progress logged for visibility
    during execution.

    Args:
        cur (psycopg2.cursor): Active database cursor.
    """
    total = len(create_table_queries)
    logger.info("Creating tables... (%d total)", total)

    for i, q in enumerate(create_table_queries, start=1):
        logger.info("Creating table %d/%d", i, total)
        cur.execute(q)

    logger.info("Finished creating tables")


def main():
    """
    Entry point for the table reset process.

    Establishes a database connection, drops existing tables,
    recreates them, and then closes the connection.
    """
    conn = create_database_connection()
    cur = conn.cursor()

    drop_tables(cur)
    create_tables(cur)

    conn.close()
    logger.info("Tables dropped and created successfully")


if __name__ == "__main__":
    main()
