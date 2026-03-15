from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window
from delta.tables import DeltaTable  # <--- Use this one, NOT 'from deltalake'
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.config import Config

logger = get_logger("SILVER_USERS")

def run_silver_users():
    spark = get_spark("silver_users_layer")
    
    # Paths
    bronze_path = str(Config.BRONZE_DIR / "users")
    silver_path = str(Config.SILVER_DIR / "users")

    try:
        logger.info("Starting Silver Users transformation (Deduplication & Upsert)")

        # 1. Read from Bronze
        # We load the Delta table we created in the previous phase
        bronze_df = spark.read.format("delta").load(bronze_path)

        # 2. Deduplication Logic
        # We use a Window function to find the most recent record for each user_id
        # based on the 'created_at' timestamp
        window_spec = Window.partitionBy("user_id").orderBy(col("created_at").desc())
        
        latest_users_df = (
            bronze_df
            .withColumn("row_num", row_number().over(window_spec))
            .filter(col("row_num") == 1)
            .drop("row_num")
        )

        # 3. The Delta MERGE (Idempotency)
        # If the table doesn't exist, we create it.
        # If it does exist, we "Merge" new data into old data.
        if not DeltaTable.isDeltaTable(spark, silver_path):
            logger.info("Initializing Silver Users Delta table.")
            latest_users_df.write.format("delta").save(silver_path)
        else:
            logger.info("Performing Upsert (MERGE) into Silver Users.")
            target_table = DeltaTable.forPath(spark, silver_path)
            
            (
                target_table.alias("target")
                .merge(
                    latest_users_df.alias("source"),
                    "target.user_id = source.user_id" # Match on Primary Key
                )
                .whenMatchedUpdateAll() # If ID exists, update details
                .whenNotMatchedInsertAll() # If ID is new, insert row
                .execute()
            )

        logger.info("Silver Users layer successfully updated.")

    except Exception as e:
        logger.error(f"Silver Users Transformation failed: {str(e)}")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    run_silver_users()
