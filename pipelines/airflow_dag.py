from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="ecommerce_lakehouse_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False
) as dag:

    # Bronze
    bronze_events = BashOperator(
        task_id="bronze_events",
        bash_command="python -m src.bronze.events_ingest"
    )

    bronze_orders = BashOperator(
        task_id="bronze_orders",
        bash_command="python -m src.bronze.orders_ingest"
    )

    bronze_users = BashOperator(
        task_id="bronze_users",
        bash_command="python -m src.bronze.users_ingest"
    )

    bronze_products = BashOperator(
        task_id="bronze_products",
        bash_command="python -m src.bronze.products_ingest"
    )

    # Silver
    silver_events = BashOperator(
        task_id="silver_events",
        bash_command="python -m src.silver.events_transform"
    )

    silver_orders = BashOperator(
        task_id="silver_orders",
        bash_command="python -m src.silver.orders_transform"
    )

    silver_users = BashOperator(
        task_id="silver_users",
        bash_command="python -m src.silver.users_transform"
    )

    silver_products = BashOperator(
        task_id="silver_products",
        bash_command="python -m src.silver.products_transform"
    )

    # Gold
    gold_product_funnel = BashOperator(
        task_id="gold_product_funnel",
        bash_command="python -m src.gold.product_funnel"
    )

    gold_user_journey = BashOperator(
        task_id="gold_user_journey",
        bash_command="python -m src.gold.user_journey"
    )

    # Pipeline Order
    [bronze_events, bronze_orders, bronze_users, bronze_products] >> \
    [silver_events, silver_orders, silver_users, silver_products] >> \
    [gold_product_funnel, gold_user_journey]