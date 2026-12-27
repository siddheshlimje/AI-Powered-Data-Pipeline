from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


PROJECT_DIR = "/opt/project"

default_args = {
    "owner": "data_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30)
}


with DAG(
    dag_id="olist_batch_pipeline",
    description="End-to-end Olist ETL pipeline",
    default_args=default_args,
    start_date=pendulum.datetime(
        2025, 1, 1, tz="Asia/Kolkata"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    tags=["olist", "etl", "data-engineering"]
) as dag:

    def python_task(task_id, script_path):
        return BashOperator(
            task_id=task_id,
            bash_command=f"python -u {PROJECT_DIR}/{script_path}",
            cwd=PROJECT_DIR
        )

    start = EmptyOperator(task_id="start_pipeline")

    validate_sources = python_task(
        "validate_source_files",
        "ingestion/validate_source_files.py"
    )

    profile_data = python_task(
        "profile_source_data",
        "ingestion/data_profiling.py"
    )

    validate_relationships = python_task(
        "validate_source_relationships",
        "ingestion/foreign_key_validation.py"
    )

    integrate_orders = python_task(
        "integrate_orders",
        "transformation/integrate_orders.py"
    )

    transform_payments = python_task(
        "transform_payments",
        "transformation/payment_analysis.py"
    )

    validate_payments = python_task(
        "validate_payments",
        "tests/validate_payments.py"
    )

    feature_engineering = python_task(
        "feature_engineering",
        "transformation/feature_engineering.py"
    )

    initialize_warehouse = python_task(
        "initialize_warehouse",
        "sql/initialize_warehouse.py"
    )

    load_customers = python_task(
        "load_dim_customers",
        "sql/upsert_dim_customers.py"
    )

    load_products = python_task(
        "load_dim_products",
        "sql/upsert_dim_products.py"
    )

    load_sellers = python_task(
        "load_dim_sellers",
        "sql/load_dim_sellers.py"
    )

    load_dates = python_task(
        "load_dim_date",
        "sql/upsert_dim_date.py"
    )

    dimensions_ready = EmptyOperator(
        task_id="dimensions_ready"
    )

    initialize_fact_orders = python_task(
        "initialize_fact_orders",
        "sql/initialize_fact_orders.py"
    )

    load_fact_orders = python_task(
        "load_fact_orders",
        "sql/load_fact_orders.py"
    )

    initialize_fact_items = python_task(
        "initialize_fact_order_items",
        "sql/initialize_fact_order_items.py"
    )

    load_fact_items = python_task(
        "load_fact_order_items",
        "sql/load_fact_order_items.py"
    )

    initialize_analytics = python_task(
        "initialize_analytics",
        "sql/initialize_analytics.py"
    )

    validate_pipeline = python_task(
        "validate_pipeline",
        "sql/validate_pipeline.py"
    )

    end = EmptyOperator(task_id="end_pipeline")

    # Task dependencies

    start >> validate_sources

    validate_sources >> [
        profile_data,
        validate_relationships
    ]

    [
        profile_data,
        validate_relationships
    ] >> integrate_orders

    (
        integrate_orders
        >> transform_payments
        >> validate_payments
        >> feature_engineering
        >> initialize_warehouse
    )

    initialize_warehouse >> [
        load_customers,
        load_products,
        load_sellers,
        load_dates
    ]

    [
        load_customers,
        load_products,
        load_sellers,
        load_dates
    ] >> dimensions_ready

    (
        dimensions_ready
        >> initialize_fact_orders
        >> load_fact_orders
        >> initialize_fact_items
        >> load_fact_items
        >> initialize_analytics
        >> validate_pipeline
        >> end
    )