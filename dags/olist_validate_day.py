from datetime import datetime
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG
from airflow.providers.standard.sensors.bash import BashSensor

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

        # Waits until NiFi has copied the day's four files to bronze
    wait_for_bronze = BashSensor(
        task_id="wait_for_bronze",
        bash_command=(
            "for t in orders order_items order_payments order_reviews; do "
            "docker exec olist-namenode-1 hdfs dfs -test -e "
            "/bronze/olist/$t/ingest_date={{ ds }}/$t.csv || exit 1; "
            "done"
        ),
        poke_interval=15,
        timeout=600,
        mode="reschedule",
    )

    # Runs silver for the orders table, inside the Spark master container
    silver_orders = BashOperator(
        task_id="silver_orders",
        bash_command=(
            "docker exec olist-spark-master-1 /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/jobs/silver.py orders {{ ds }}"
        ),
    )
    
    silver_order_items = BashOperator(
        task_id="silver_order_items",
        bash_command=(
            "docker exec olist-spark-master-1 /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/jobs/silver.py order_items {{ ds }}"
        ),
    )

    silver_order_payments = BashOperator(
        task_id="silver_order_payments",
        bash_command=(
            "docker exec olist-spark-master-1 /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/jobs/silver.py order_payments {{ ds }}"
        ),
    )

    silver_order_reviews = BashOperator(
        task_id="silver_order_reviews",
        bash_command=(
            "docker exec olist-spark-master-1 /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/jobs/silver.py order_reviews {{ ds }}"
        ),
    )

    gold_fct_orders = BashOperator(
        task_id="gold_fct_orders",
        bash_command=(
            "docker exec olist-spark-master-1 /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/jobs/gold_fct_orders.py {{ ds }}"
        ),
    )

    gold_sales_by_state = BashOperator(
        task_id="gold_sales_by_state",
        bash_command=(
            "docker exec olist-spark-master-1 /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/jobs/gold_daily_sales_by_state.py {{ ds }}"
        ),
    )

    gold_sales_by_category = BashOperator(
        task_id="gold_sales_by_category",
        bash_command=(
            "docker exec olist-spark-master-1 /opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "/opt/spark/jobs/gold_daily_sales_by_category.py {{ ds }}"
        ),
    )
    
    wait_for_day >> validate_day >> wait_for_bronze >> silver_orders >> silver_order_items >> silver_order_payments >> silver_order_reviews
    silver_order_reviews >> gold_fct_orders >> gold_sales_by_state >> gold_sales_by_category