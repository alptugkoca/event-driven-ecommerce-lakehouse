from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql import functions as F
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.schemas.events import EVENTS_SCHEMA
from src.common.config import Config

logger = get_logger("BRONZE_EVENTS_STREAM")


def run_events_stream():

    spark = get_spark("bronze_events_stream")

    input_path = str(Config.RAW_DIR / "events")
    output_path = str(Config.BRONZE_DIR / "events")

    logger.info("Starting event stream ingestion")

    events_stream = (
        spark.readStream
        .format("json")
        .option("recursiveFileLookup", "true")
        .schema(EVENTS_SCHEMA)
        .load(input_path)
    )

    bronze_events = (
        events_stream
        .withColumn("event_type",
            F.coalesce(
                F.col("event_type"),
                F.regexp_extract(input_file_name(), r"events/([^/]+)/", 1)
            )
        )
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("ingested_at", current_timestamp())
    )

    query = (
        bronze_events.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(Config.DATA_DIR / "checkpoints/events"))
        .start(output_path)
    )

    query.awaitTermination()


if __name__ == "__main__":
    run_events_stream()