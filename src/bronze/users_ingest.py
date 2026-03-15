from pyspark.sql.functions import current_timestamp
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.schemas.users import USERS_SCHEMA
from src.common.config import Config

# Initialize logger
logger = get_logger("BRONZE_USERS")

def run_bronze_users():
    spark = get_spark("bronze_users_ingestion")
    
    # Paths (Explicitly converted to strings for Spark/Hadoop)
    input_path = str(Config.RAW_DIR / "users")
    output_path = str(Config.BRONZE_DIR / "users")

    try:
        logger.info(f"Starting Bronze Users ingestion from: {input_path}")

        # 1. Read Raw CSV
        raw_users_df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .schema(USERS_SCHEMA)
            .load(input_path)
        )

        # 2. Add Metadata
        # Adding 'ingested_at' helps in troubleshooting data freshness issues
        bronze_users_df = raw_users_df.withColumn("ingested_at", current_timestamp())

        # 3. Write to Delta
        logger.info(f"Saving Users to Bronze Delta table at: {output_path}")
        (
            bronze_users_df.write
            .format("delta")
            .mode("append")
            .save(output_path)
        )
        
        logger.info("Bronze Users Ingestion job completed successfully.")

    except Exception as e:
        logger.error(f"Critical error in Users ingestion: {str(e)}")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    run_bronze_users()
