from pyspark.sql.functions import current_timestamp
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.schemas.products import PRODUCTS_SCHEMA
from src.common.config import Config

# Initialize logger
logger = get_logger("BRONZE_PRODUCTS")

def run_bronze_products():
    spark = get_spark("bronze_products_ingestion")
    
    # Paths
    input_path = str(Config.RAW_DIR / "products")
    output_path = str(Config.BRONZE_DIR / "products")

    try:
        logger.info(f"Starting Bronze Products ingestion from: {input_path}")

        # 1. Read Raw CSV
        # We use the PRODUCTS_SCHEMA to ensure price is Double and is_active is Boolean
        raw_products_df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .schema(PRODUCTS_SCHEMA)
            .load(input_path)
        )

        # 2. Add Metadata
        # This helps us track exactly when a product update was ingested
        bronze_products_df = raw_products_df.withColumn("ingested_at", current_timestamp())

        # 3. Write to Delta
        logger.info(f"Saving Products to Bronze Delta table at: {output_path}")
        (
            bronze_products_df.write
            .format("delta")
            .mode("append")
            .save(output_path)
        )
        
        logger.info("Bronze Products Ingestion job completed successfully.")

    except Exception as e:
        logger.error(f"Critical error in Products ingestion: {str(e)}")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    run_bronze_products()
