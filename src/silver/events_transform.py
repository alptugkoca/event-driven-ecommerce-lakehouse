from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.config import Config

def transform_events(spark, logger):

    """
    Refines Bronze Events into a clean, deduplicated Silver Delta Table
    """

    # Resolve Path using Central Config
    bronze_path = str(Config.BRONZE_DIR / "events")
    silver_path = str(Config.SILVER_DIR / "events")

    logger.info(f" Reading Bronze Events from {bronze_path}")

    # ============================================================
    # 1. Read Bronze Events
    # Bronze events are already unified & partitioned
    # ============================================================

    bronze_events = spark.read.format("delta").load(bronze_path)

    # ============================================================
    # 2. Select & Enforce Schema (column-level control)
    # ============================================================

    events = bronze_events.select(
        "event_id",
        "event_type",
        "user_id",
        "product_id",
        "event_timestamp",
        "created_at",
        "event_date"   # partition column from Bronze
    )

    # ============================================================
    # 3. Data Quality Filters
    # ============================================================

    events = events.filter(
        F.col("event_id").isNotNull() &
        F.col("event_type").isNotNull() &
        F.col("user_id").isNotNull() &
        F.col("event_timestamp").isNotNull() &
        F.col("created_at").isNotNull()
    )

    # ============================================================
    # 4. Deduplication (latest record per event_id)
    # ============================================================

    window = Window.partitionBy("event_id").orderBy(F.col("created_at").desc())

    deduplicated_events = (
        events
        .withColumn("row_number", F.row_number().over(window))
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )

    # ============================================================
    # 5. Silver Delta Merge (Idempotency)
    # ============================================================

    if not DeltaTable.isDeltaTable(spark, silver_path):
        logger.info("Initializing Silver Events Delta Table (Partitioned by Date)")
        (
            deduplicated_events.write
            .format("delta")
            .partitionBy("event_date")
            .save(silver_path)
        )
    else:
        logger.info("Merging data into existing Silver Events Delta table")
        target_table = DeltaTable.forPath(spark, silver_path)

        (
            target_table.alias("target")
            .merge(
                deduplicated_events.alias("source"),
                "target.event_id = source.event_id"
            )
            .whenNotMatchedInsertAll() #Since events are generally immutable, only insert new ones
            .execute()
        )

if __name__ == "__main__":
    logger = get_logger("SILVER_EVENTS")
    spark = get_spark("silver_events_transformation")

    try:

        transform_events(spark, logger)
        logger.info("Silver Events transformation completed successfully")
    except Exception as e:
        logger.error(f"Error in Silver Events transformation: {str(e)}")
        raise e
    finally:
        spark.stop() 