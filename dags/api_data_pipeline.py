from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

from api_data_extraction.tasks.api_data_task import extract_and_save_posts_csv, store_csv_to_db, fetch_api_data

DEFAULT_ARGS = {
    'owner': 'sajib',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

DAG_ID = "api_data_pipeline"

with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 8, 17),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    out_dir = "/Users/ashiqurrahman/DE_Projects/airflow29_home/dags/api_data_extraction/data"
    dsn = "postgresql://postgres:0000@127.0.0.1:5432/sajib"

    # Task 1: Fetch API and save CSV
    fetch_task = PythonOperator(
        task_id="fetch_api_task",
        python_callable=fetch_api_data,
        op_kwargs={
            "ts_nodash": "{{ ts_nodash }}",
            "url": "https://jsonplaceholder.typicode.com/posts",
            "out_dir": out_dir
        }
    )

    # Task 2: Store CSV to Postgres
    store_task = PythonOperator(
        task_id="store_csv_to_db_task",
        python_callable=store_csv_to_db,
        op_kwargs={
            "ts_nodash": "{{ ts_nodash }}",
            "csv_file": f"{out_dir}/api_{{{{ ts_nodash }}}}.csv",
            # "csv_file": f"{out_dir}/posts_export.csv", # direct file
            "dsn": dsn
        }
    )

    # Task 3: Extract posts from Postgres to CSV
    export_task = PythonOperator(
        task_id="export_posts_csv_task",
        python_callable=extract_and_save_posts_csv,
        op_kwargs={
            "ts_nodash": "{{ ts_nodash }}",
            "dsn": dsn
        }
    )

    # Set task order
    fetch_task >> store_task >> export_task
