from src.bronze.events_ingest import run_bronze_events
from src.bronze.orders_ingest import run_bronze_orders
from src.bronze.users_ingest import run_bronze_users
from src.bronze.products_ingest import run_bronze_products

from src.silver.events_transform import run_silver_events
from src.silver.orders_transform import run_silver_orders
from src.silver.users_transform import run_silver_users
from src.silver.products_transform import run_silver_products

from src.gold.product_funnel import run_product_funnel
from src.gold.user_journey import run_user_journey


def run_pipeline():

    print("\nStarting Event-Driven Lakehouse Pipeline\n")

    # Bronze Layer
    print("Running Bronze Layer...")
    run_bronze_events()
    run_bronze_orders()
    run_bronze_users()
    run_bronze_products()
    print("Bronze Layer Completed\n")

    # Silver Layer
    print("Running Silver Layer...")
    run_silver_events()
    run_silver_orders()
    run_silver_users()
    run_silver_products()
    print("Silver Layer Completed\n")

    # Gold Layer
    print("Running Gold Layer...")
    run_product_funnel()
    run_user_journey()
    print("Gold Layer Completed\n")

    print("Pipeline Finished Successfully\n")


if __name__ == "__main__":
    run_pipeline()