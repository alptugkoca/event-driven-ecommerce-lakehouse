from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.config import Config

def transform_products(spark, logger):

    # 1. Resolve Paths using Central Config
    
    bronze_path = str(Config.BRONZE_DIR / "products")
    silver_path = str(Config.SILVER_DIR / "products")

    logger.info(f" Reading Bronze Products from {bronze_path}")

    # 2. Read from Bronze Delta Table

    bronze_products = spark.read.format("delta").load(bronze_path)

    # 3. Data Quality & Financial Precision

    # 3.1 Data Quality Checks

    initial_count = bronze_products.count()

    products_cleaned = bronze_products.filter(
        F.col("product_id").isNotNull() &
        F.col("product_name").isNotNull() &
        F.col("category").isNotNull() &
        F.col("price").isNotNull() &
        F.col("is_active").isNotNull() &
        F.col("created_at").isNotNull()
    )

    final_count = products_cleaned.count()
    dropped_count = initial_count - final_count

    if dropped_count > 0:
        logger.warning(f"Data Quality Check: Dropped {dropped_count} invalid product records.")

    # 3.2 Financial Precision & Schema Selection

    products_final = products_cleaned.select(
        "product_id",
        "product_name",
        "category",
        F.col("price").cast("decimal(10,2)").alias("price"),
        "currency",
        "is_active",
        "created_at"
    )

    # 4 Deduplication (Latest record per product_id)

    window_spec = Window.partitionBy("product_id").orderBy(F.col("created_at").desc())

    deduplicated_products = (
        products_final
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    # 5. Delta Merge (Idempotency)

    if not DeltaTable.isDeltaTable(spark, silver_path):
        logger.info("Initializing Silver Products Delta Table")
        deduplicated_products.write.format("delta").save(silver_path)
    else:
        logger.info("Merging data into existing Silver Products table")
        target_table = DeltaTable.forPath(spark, silver_path)
        
        (
            target_table.alias("target")
            .merge(
                deduplicated_products.alias("source"),
                "target.product_id = source.product_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

if __name__ == "__main__":
    logger = get_logger("SILVER_PRODUCTS")
    spark = get_spark("silver_products_transformation")

    try:
        transform_products(spark, logger)
        logger.info("Silver Products transformation completed successfully")
    except Exception as e:
        logger.error(f"Error in Silver Products transformation: {str(e)}")
        raise e
    finally:
        spark.stop()