from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


default_args = {
    "owner": "data_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1)
}


with DAG(
    dag_id="first_pipeline_dag",
    description="First Olist Airflow workflow",
    default_args=default_args,
    start_date=pendulum.datetime(
        2025, 1, 1, tz="Asia/Kolkata"
    ),
    schedule=None,
    catchup=False,
    tags=["olist", "learning"]
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    test_database = BashOperator(
        task_id="test_database_connection",
        bash_command=(
            "python /opt/project/sql/"
            "database_connection.py"
        )
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> test_database >> end