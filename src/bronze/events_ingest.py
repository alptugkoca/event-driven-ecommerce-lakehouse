from pyspark.sql import functions as F
from pyspark.sql.functions import current_timestamp, input_file_name

from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.schemas.events import EVENTS_SCHEMA
from src.common.config import Config


logger = get_logger("BRONZE_EVENTS")


def run_bronze_events():
    spark = get_spark("bronze_events_ingestion")

    input_path = str(Config.RAW_DIR / "events")
    output_path = str(Config.BRONZE_DIR / "events")

    try:
        logger.info(f"Starting Bronze Events ingestion from: {input_path}")

        # 1. Read raw JSON events recursively from subfolders
        raw_events_df = (
            spark.read
            .format("json")
            .option("recursiveFileLookup", "true")
            .schema(EVENTS_SCHEMA)
            .load(input_path)
        )

        # 2. Add metadata and fix missing event fields
        bronze_events_df = (
            raw_events_df
            .withColumn("ingested_at", current_timestamp())
            .withColumn("source_file", input_file_name())
            .withColumn(
                "event_type",
                F.coalesce(
                    F.col("event_type"),
                    F.regexp_extract("source_file", r"events/([^/]+)/", 1)
                )
            )
            .withColumn("event_date", F.to_date("event_timestamp"))
        )

        # 3. Write to Bronze Delta
        (
            bronze_events_df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .partitionBy("event_date")
            .save(output_path)
        )

        logger.info(f"Successfully wrote events to {output_path}")

    except Exception as e:
        logger.error(f"Error during Events ingestion: {str(e)}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    run_bronze_events()