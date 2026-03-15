from pyspark.sql.functions import current_timestamp
from src.common.spark_session import get_spark
from src.common.logger import get_logger 
from src.common.schemas.orders import ORDERS_SCHEMA
from src.common.config import Config

# Initialize logger
logger = get_logger("BRONZE_ORDERS")

def run_bronze_orders():
    # 1. Initialize Spark
    spark = get_spark("bronze_orders_ingestion")
    logger.info("Spark session initialized for Orders Ingestion.")

    # 2. Prepare Paths (Converted to strings for Spark compatibility)
    input_path = str(Config.RAW_DIR / "orders")
    output_path = str(Config.BRONZE_DIR / "orders")

    try:
        # 3. Read Raw Data
        logger.info(f"Reading raw CSV data from: {input_path}")
        raw_df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .schema(ORDERS_SCHEMA)
            .load(input_path)
        )

        # 4. Transform (Add Metadata)
        bronze_df = raw_df.withColumn("ingested_at", current_timestamp())

        # 5. Write to Delta
        logger.info(f"Writing data to Bronze Delta table at: {output_path}")
        (
            bronze_df.write
            .format("delta")
            .mode("append")
            .save(output_path)
        )
        
        logger.info("Bronze Orders Ingestion job finished successfully.")

    except Exception as e:
        logger.error(f"Ingestion failed for Orders: {str(e)}")
        raise e # Ensure the orchestration tool knows the job failed

    finally:
        spark.stop()

if __name__ == "__main__":
    run_bronze_orders()
