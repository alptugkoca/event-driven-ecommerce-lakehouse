from pyspark.sql import functions as F
from src.common.spark_session import get_spark
from src.common.logger import get_logger
from src.common.config import Config

logger = get_logger("GOLD_USER_JOURNEY")

def run_user_journey():
    spark = get_spark("gold_user_journey")

    bronze_events_path = str(Config.BRONZE_DIR / "events")
    bronze_order_path = str(Config.BRONZE_DIR / "orders")
    gold_output_path = str(Config.GOLD_DIR / "user_journey")

    try:
        logger.info("Starting User Journey aggregation")

        events_df = spark.read.format("delta").load(bronze_events_path)
        orders_df = spark.read.format("delta").load(bronze_order_path)

        event_metrics = (
            events_df.groupBy("user_id")
            .agg(
                F.sum(F.when(F.col("event_type") == "page_view",1).otherwise(0)).alias("views"),
                F.sum(F.when(F.col("event_type") == "add_to_cart",1).otherwise(0)).alias("carts"),
                F.sum(F.when(F.col("event_type") == "purchase",1).otherwise(0)).alias("purchases"),
                F.sum(F.when(F.col("event_type") == "checkout",1).otherwise(0)).alias("checkouts"),
                F.countDistinct("product_id").alias("distinct_products_touched")
            )
        )
        order_metrics = (
            orders_df.groupBy("user_id")
            .agg(
                F.countDistinct("order_id").alias("orders_count"),
                F.round(F.sum("total_amount"), 2).alias("total_revenue")
            )
        )

        user_journey = (
            event_metrics.alias("e")
            .join(order_metrics.alias("o"), "user_id", "left")
            .fillna({
                "orders_count": 0,
                "total_revenue": 0
            })
            .withColumn(
                "cart_rate",
                F.when(F.col("views") > 0, F.round(F.col("carts") / F.col("views"), 4)).otherwise(0)
            )
            .withColumn(
                "purchase_rate",
                F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)).otherwise(0)
            )
            .withColumn(
                "checkout_rate",
                F.when(F.col("views") > 0, F.round(F.col("checkouts") / F.col("views"), 4)).otherwise(0)
            )
        )

        (
            user_journey.write
            .format("delta")
            .mode("overwrite")
            .save(gold_output_path)
        )

        logger.info(f"Successfully wrote user journey metrics to {gold_output_path}")
    
    except Exception as e:
        logger.error(f"Error creating user journey: {str(e)}")
        raise
    
    finally:
        spark.stop()

if __name__ == "__main__":
    run_user_journey()