from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime, timedelta

import landing_to_bronze
import bronze_to_silver
import silver_to_gold

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="ekorohodov_de_final",
    default_args=default_args, 
    schedule=None,
    catchup=False,
    tags=['ekorohodov']
) as dag:
    task_landing_to_bronze = PythonOperator(
        task_id="landing_to_bronze",
        python_callable=landing_to_bronze.process,
    )

    task_bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=bronze_to_silver.process,
    )

    task_silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=silver_to_gold.process,
    )

    task_landing_to_bronze >> task_bronze_to_silver >> task_silver_to_gold