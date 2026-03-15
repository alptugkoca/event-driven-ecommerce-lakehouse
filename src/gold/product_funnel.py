from pyspark.sql import functions as F
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.config import Config

logger = get_logger("GOLD_PRODUCT_FUNNEL")

def run_product_funnel():

    spark = get_spark("gold_product_funnel")

    bronze_events_path = str(Config.BRONZE_DIR / "events")
    gold_output_path = str(Config.GOLD_DIR / "product_funnel")

    try:
        
        logger.info("Starting Product Funnel aggregation")

        events_df = spark.read.format("delta").load(bronze_events_path)

        funnel_df = (
            events_df
            .groupBy("event_date","product_id")
            .agg(
                F.sum(F.when(F.col("event_type") == "page_view",1).otherwise(0)).alias("views"),
                F.sum(F.when(F.col("event_type") == "add_to_cart",1).otherwise(0)).alias("carts"),
                F.sum(F.when(F.col("event_type") == "checkout",1).otherwise(0)).alias("checkouts"),
                F.sum(F.when(F.col("event_type") == "purchase",1).otherwise(0)).alias("purchases")
            )
        )

        funnel_metrics = (
            funnel_df
            .withColumn("cart_rate", F.round(F.when(F.col("views") > 0, F.col("carts") / F.col("views")).otherwise(0), 4))
            .withColumn("purchase_rate", F.round(F.when(F.col("views") > 0, F.col("purchases") / F.col("views")).otherwise(0), 4))
            .withColumn("checkout_rate", F.round(F.when(F.col("views") > 0, F.col("checkouts") / F.col("views")).otherwise(0), 4))
            .withColumn("processed_at", F.current_timestamp())
        )

        (
            funnel_metrics.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("event_date")
            .save(gold_output_path)
        )

        logger.info(f"Successfully wrote product funnel metrics to {gold_output_path}")



    except Exception as e:
        logger.error(f"Error creating product funnel: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    run_product_funnel()