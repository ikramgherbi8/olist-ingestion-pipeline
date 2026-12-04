from datetime import datetime
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG

with DAG(
    dag_id="olist_validate_day",
    start_date=datetime(2017, 6, 1),
    end_date=datetime(2017, 6, 3),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
) as dag:

    # Waits until the last file of the day exists in the landing folder
    wait_for_day = FileSensor(
        task_id="wait_for_day",
        filepath="/opt/airflow/data/landing/{{ ds }}/order_reviews.csv",
        poke_interval=5,
        timeout=600,
        mode="reschedule",
    )

    # Runs the validation for that day (relative paths, so cd first)
    validate_day = BashOperator(
        task_id="validate_day",
        bash_command="cd /opt/airflow && python src/validate.py --day {{ ds }}",
    )

    wait_for_day >> validate_day