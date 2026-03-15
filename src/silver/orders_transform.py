from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.config import Config


def transform_orders(spark, logger):
    bronze_orders_path = str(Config.BRONZE_DIR / "orders")
    bronze_users_path = str(Config.BRONZE_DIR / "users")
    silver_orders_path = str(Config.SILVER_DIR / "orders")

    logger.info("Loading tables for the Silver Orders transformation")

    orders_df = spark.read.format("delta").load(bronze_orders_path)
    users_df = spark.read.format("delta").load(bronze_users_path)

    # 1. Deduplicate orders by order_id, keeping the latest ingested record
    window_spec = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())

    orders_dedup = (
        orders_df
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    # 2. Deduplicate users by user_id, keeping the latest ingested record
    users_window = Window.partitionBy("user_id").orderBy(F.col("ingested_at").desc())

    users_dedup = (
        users_df
        .withColumn("row_num", F.row_number().over(users_window))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    # 3. Join orders with users and derive Silver-level fields
    enriched_orders = (
        orders_dedup.alias("o")
        .join(users_dedup.alias("u"), "user_id", "inner")
        .select(
            F.col("o.order_id"),
            F.col("o.user_id"),
            F.to_timestamp(F.col("o.order_timestamp")).alias("order_timestamp"),
            F.to_date(F.col("o.order_timestamp")).alias("order_date"),
            F.col("o.status"),
            F.col("o.total_amount").cast("decimal(10,2)").alias("total_amount"),
            F.col("o.currency"),
            F.col("u.country").alias("user_country"),
            F.col("o.created_at"),
            F.current_timestamp().alias("silver_processed_at")
        )
    )

    # 4. Delta write / merge
    if not DeltaTable.isDeltaTable(spark, silver_orders_path):
        logger.info("First run: Creating Silver Orders Delta table")

        (
            enriched_orders.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("order_date")
            .save(silver_orders_path)
        )

    else:
        logger.info("Subsequent run: Merging into existing Silver Orders Delta table")
        target = DeltaTable.forPath(spark, silver_orders_path)

        (
            target.alias("t")
            .merge(enriched_orders.alias("s"), "t.order_id = s.order_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )


if __name__ == "__main__":
    logger = get_logger("SILVER_ORDERS")
    spark = get_spark("silver_orders_transform")

    try:
        transform_orders(spark, logger)
        logger.info("Silver Orders transformation completed successfully.")
    except Exception as e:
        logger.error(f"Error in Silver Orders transformation: {str(e)}")
        raise e
    finally:
        spark.stop()