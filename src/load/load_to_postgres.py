import logging
from pathlib import Path

from pyspark.sql import SparkSession


# -----------------------------------
# Logging Configuration
# -----------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# -----------------------------------
# Base Paths
# -----------------------------------

BASE_DIR = Path(__file__).resolve().parents[2]

USER_SESSIONS_PATH = str(
    BASE_DIR / "data/silver/user_sessions"
)

USER_DAILY_ACTIVITY_PATH = str(
    BASE_DIR / "data/silver/user_daily_activity"
)


# -----------------------------------
# PostgreSQL Configuration
# -----------------------------------

POSTGRES_HOST = "localhost"
POSTGRES_PORT = 5432

POSTGRES_DB = "analytics"

POSTGRES_USER = "de_user"
POSTGRES_PASSWORD = "de_password"

JDBC_URL = (
    f"jdbc:postgresql://"
    f"{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

JDBC_PROPERTIES = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver"
}


# -----------------------------------
# Main Function
# -----------------------------------

def main():

    logger.info(
        "Starting Silver -> PostgreSQL Loader"
    )

    # -----------------------------------
    # Spark Session
    # -----------------------------------

    spark = (
        SparkSession.builder
        .appName("LoadSilverToPostgres")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.7.3"
        )
        .getOrCreate()
    )

    logger.info("Spark session started")

    try:

        # -----------------------------------
        # Read Silver Layer Data
        # -----------------------------------

        logger.info(
            "Reading user_sessions parquet"
        )

        user_sessions_df = (
            spark.read
            .parquet(USER_SESSIONS_PATH)
        )

        logger.info(
            f"user_sessions rows: "
            f"{user_sessions_df.count()}"
        )

        logger.info(
            "Reading user_daily_activity parquet"
        )

        user_daily_activity_df = (
            spark.read
            .parquet(USER_DAILY_ACTIVITY_PATH)
        )

        logger.info(
            f"user_daily_activity rows: "
            f"{user_daily_activity_df.count()}"
        )

        # -----------------------------------
        # Load user_sessions Table
        # -----------------------------------

        logger.info(
            "Writing analytics.user_sessions table"
        )

        (
            user_sessions_df.write
            .mode("overwrite")
            .jdbc(
                url=JDBC_URL,
                table="analytics.user_sessions",
                properties=JDBC_PROPERTIES
            )
        )

        logger.info(
            "analytics.user_sessions loaded successfully"
        )

        # -----------------------------------
        # Load user_daily_activity Table
        # -----------------------------------

        logger.info(
            "Writing analytics.user_daily_activity table"
        )

        (
            user_daily_activity_df.write
            .mode("overwrite")
            .jdbc(
                url=JDBC_URL,
                table="analytics.user_daily_activity",
                properties=JDBC_PROPERTIES
            )
        )

        logger.info(
            "analytics.user_daily_activity loaded successfully"
        )

        logger.info(
            "Silver -> PostgreSQL load completed successfully"
        )

    except Exception as e:

        logger.exception(
            f"Silver -> PostgreSQL load failed: {e}"
        )

        raise

    finally:

        spark.stop()

        logger.info("Spark session stopped")


# -----------------------------------
# Entry Point
# -----------------------------------

if __name__ == "__main__":
    main()