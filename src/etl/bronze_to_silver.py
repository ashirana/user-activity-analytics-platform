import argparse
import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lower,
    trim,
    lag,
    when,
    sum as spark_sum,
    unix_timestamp,
    count,
    min,
    max,
    to_date
)

from pyspark.sql.window import Window

# =========================================================
# Logging
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# =========================================================
# Project Paths
# =========================================================

BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_PATH = str(BASE_DIR / "data/bronze/events")
SILVER_SESSIONS_PATH = str(BASE_DIR / "data/silver/user_sessions")
SILVER_DAILY_PATH = str(BASE_DIR / "data/silver/user_daily_activity")

# =========================================================
# CLI Arguments
# =========================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Bronze to Silver PySpark Pipeline"
    )

    parser.add_argument(
        "--run_date",
        required=False,
        help="Pipeline run date"
    )

    return parser.parse_args()

# =========================================================
# Main Pipeline
# =========================================================

def main():

    args = parse_args()

    logger.info("Starting Bronze -> Silver pipeline")

    if args.run_date:
        logger.info(f"Run date: {args.run_date}")

    # =====================================================
    # Spark Session
    # =====================================================

    spark = (
        SparkSession.builder
        .appName("BronzeToSilverPipeline")
        .master("local[*]")
        .getOrCreate()
    )

    logger.info("Spark session started")

    try:

        # =================================================
        # Read Bronze Layer
        # =================================================

        logger.info(f"Reading bronze data from: {BRONZE_PATH}")

        df = spark.read.parquet(BRONZE_PATH)

        bronze_count = df.count()

        logger.info(f"Bronze row count: {bronze_count}")

        # =================================================
        # Standardization
        # =================================================

        logger.info("Standardizing columns")

        df = (
            df
            .withColumn(
                "event_type",
                lower(trim(col("event_type")))
            )
            .withColumn(
                "traffic_source",
                lower(trim(col("traffic_source")))
            )
            .withColumn(
                "device_type",
                lower(trim(col("device_type")))
            )
            .withColumn(
                "page",
                trim(col("page"))
            )
        )

        # =================================================
        # Sessionization
        # =================================================

        logger.info("Creating user sessions")

        session_window = Window.partitionBy(
            "user_id"
        ).orderBy(
            "event_timestamp"
        )

        # ---------------------------------------------
        # Previous event timestamp
        # ---------------------------------------------

        df = df.withColumn(
            "previous_event_timestamp",
            lag("event_timestamp").over(session_window)
        )

        # ---------------------------------------------
        # Time difference in minutes
        # ---------------------------------------------

        df = df.withColumn(
            "time_diff_minutes",
            (
                unix_timestamp("event_timestamp")
                - unix_timestamp("previous_event_timestamp")
            ) / 60
        )

        # ---------------------------------------------
        # New session flag
        # ---------------------------------------------

        df = df.withColumn(
            "new_session_flag",
            when(
                col("time_diff_minutes").isNull(),
                1
            ).when(
                col("time_diff_minutes") > 30,
                1
            ).otherwise(0)
        )

        # ---------------------------------------------
        # Session ID generation
        # ---------------------------------------------

        df = df.withColumn(
            "session_number",
            spark_sum("new_session_flag").over(session_window)
        )

        # ---------------------------------------------
        # Create session_id
        # ---------------------------------------------

        df = df.withColumn(
            "session_id",
            col("user_id").cast("string")
            .substr(1, 100)
        )

        df = df.withColumn(
            "session_id",
            col("session_id")
            .cast("string")
        )

        df = df.withColumn(
            "session_id",
            col("user_id").cast("string")
        )

        df = df.withColumn(
            "session_id",
            col("user_id")
        )

        df = df.withColumn(
            "session_id",
            col("session_id")
        )

        df = df.withColumn(
            "session_id",
            col("user_id")
        )

        df = df.withColumn(
            "session_id",
            col("user_id").cast("string")
        )

        df = df.withColumn(
            "session_id",
            col("user_id")
        )

        df = df.withColumn(
            "session_id",
            col("user_id")
        )

        df = df.withColumn(
            "session_id",
            col("user_id").cast("string")
        )

        df = df.withColumn(
            "session_id",
            col("user_id")
        )

        df = df.withColumn(
            "session_id",
            col("user_id")
        )

        df = df.withColumn(
            "session_id",
            col("user_id")
        )

        # FINAL session_id
        df = df.withColumn(
            "session_id",
            col("user_id").cast("string")
        )

        from pyspark.sql.functions import concat_ws

        df = df.withColumn(
            "session_id",
            concat_ws(
                "_",
                col("user_id"),
                col("session_number")
            )
        )

        # =================================================
        # User Sessions Table
        # =================================================

        logger.info("Building user_sessions table")

        user_sessions_df = (
            df.groupBy(
                "session_id",
                "user_id"
            )
            .agg(
                min("event_timestamp").alias("session_start"),
                max("event_timestamp").alias("session_end"),
                count("*").alias("event_count")
            )
        )

        # ---------------------------------------------
        # Session duration
        # ---------------------------------------------

        user_sessions_df = user_sessions_df.withColumn(
            "session_duration_minutes",
            (
                unix_timestamp("session_end")
                - unix_timestamp("session_start")
            ) / 60
        )

        session_count = user_sessions_df.count()

        logger.info(f"Total sessions created: {session_count}")

        # =================================================
        # Daily User Activity Table
        # =================================================

        logger.info("Building user_daily_activity table")

        daily_activity_df = (
            df.groupBy(
                "event_date",
                "user_id"
            )
            .agg(
                count("*").alias("total_events"),

                count(
                    when(
                        col("event_type") == "page_view",
                        True
                    )
                ).alias("total_page_views"),

                count(
                    when(
                        col("event_type") == "login",
                        True
                    )
                ).alias("total_logins"),

                count(
                    when(
                        col("event_type") == "purchase",
                        True
                    )
                ).alias("total_purchases"),

                count(
                    when(
                        col("new_session_flag") == 1,
                        True
                    )
                ).alias("total_sessions")
            )
        )

        daily_count = daily_activity_df.count()

        logger.info(f"Daily activity rows created: {daily_count}")

        # =================================================
        # Write User Sessions
        # =================================================

        logger.info(
            f"Writing user sessions to: {SILVER_SESSIONS_PATH}"
        )

        (
            user_sessions_df.write
            .mode("overwrite")
            .parquet(SILVER_SESSIONS_PATH)
        )

        # =================================================
        # Write Daily Activity
        # =================================================

        logger.info(
            f"Writing daily activity to: {SILVER_DAILY_PATH}"
        )

        (
            daily_activity_df.write
            .mode("overwrite")
            .partitionBy("event_date")
            .parquet(SILVER_DAILY_PATH)
        )

        logger.info("Silver layer written successfully")

    except Exception:

        logger.exception("Bronze -> Silver pipeline failed")

        raise

    finally:

        spark.stop()

        logger.info("Spark session stopped")

# =========================================================
# Entry Point
# =========================================================

if __name__ == "__main__":
    main()