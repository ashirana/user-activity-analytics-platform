import argparse
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    to_date
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# =========================================================
# Logging Configuration
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# =========================================================
# Paths
# =========================================================

RAW_PATH = "data/raw/events/"
BRONZE_PATH = "data/bronze/events/"

# =========================================================
# Explicit Schema
# =========================================================

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("page", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("traffic_source", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("country", StringType(), True)
])

# =========================================================
# CLI Arguments
# =========================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Raw to Bronze PySpark Pipeline"
    )

    parser.add_argument(
        "--run_date",
        required=False,
        help="Pipeline run date (YYYY-MM-DD)"
    )

    return parser.parse_args()

# =========================================================
# Main Pipeline
# =========================================================

def main():

    args = parse_args()

    logger.info("Starting Raw -> Bronze pipeline")

    if args.run_date:
        logger.info(f"Run date: {args.run_date}")

    # =====================================================
    # Spark Session
    # =====================================================

    spark = (
        SparkSession.builder
        .appName("RawToBronzePipeline")
        .master("local[*]")
        .getOrCreate()
    )

    logger.info("Spark session started")

    try:

        # =================================================
        # Read Raw JSON Data
        # =================================================

        logger.info(f"Reading raw data from: {RAW_PATH}")

        df = (
            spark.read
            .schema(schema)
            .json(RAW_PATH)
        )

        raw_count = df.count()

        logger.info(f"Initial raw row count: {raw_count}")

        # =================================================
        # Timestamp Conversion
        # =================================================

        logger.info("Converting event_timestamp to timestamp type")

        df = df.withColumn(
            "event_timestamp",
            to_timestamp(col("event_timestamp"))
        )

        # =================================================
        # Data Quality Checks
        # =================================================

        # -----------------------------
        # Null event_id
        # -----------------------------

        before_count = df.count()

        df = df.filter(
            col("event_id").isNotNull()
        )

        after_count = df.count()

        logger.info(
            f"Removed {before_count - after_count} rows with null event_id"
        )

        # -----------------------------
        # Null user_id
        # -----------------------------

        before_count = df.count()

        df = df.filter(
            col("user_id").isNotNull()
        )

        after_count = df.count()

        logger.info(
            f"Removed {before_count - after_count} rows with null user_id"
        )

        # -----------------------------
        # Null timestamp
        # -----------------------------

        before_count = df.count()

        df = df.filter(
            col("event_timestamp").isNotNull()
        )

        after_count = df.count()

        logger.info(
            f"Removed {before_count - after_count} rows with null timestamps"
        )

        # =================================================
        # Deduplication
        # =================================================

        logger.info("Dropping duplicate event_ids")

        before_dedup = df.count()

        df = df.dropDuplicates(["event_id"])

        after_dedup = df.count()

        logger.info(
            f"Removed {before_dedup - after_dedup} duplicate rows"
        )

        # =================================================
        # Add Partition Column
        # =================================================

        logger.info("Adding event_date partition column")

        df = df.withColumn(
            "event_date",
            to_date(col("event_timestamp"))
        )

        cleaned_count = df.count()

        logger.info(f"Final cleaned row count: {cleaned_count}")

        # =================================================
        # Write Bronze Layer
        # =================================================

        logger.info(f"Writing bronze parquet data to: {BRONZE_PATH}")

        (
            df.write
            .mode("overwrite")
            .partitionBy("event_date")
            .parquet(BRONZE_PATH)
        )

        logger.info("Bronze layer written successfully")

    except Exception as e:

        logger.exception("Raw -> Bronze pipeline failed")

        raise

    finally:

        spark.stop()

        logger.info("Spark session stopped")

# =========================================================
# Entry Point
# =========================================================

if __name__ == "__main__":
    main()