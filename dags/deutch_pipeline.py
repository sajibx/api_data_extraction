from datetime import timedelta, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from api_data_extraction.tasks.deutch_task import fetch_and_store_file

default_args = {
    "owner": "sajib",
    "start_date": datetime(2025, 8, 8),
    "retries": 0,
    "depends_on_past": False,
}

with DAG(
    "deutch_pipeline",
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=2),
) as dag:

    run_ts = "{{ ts_nodash }}"

    fetch_store_simple = PythonOperator(
        task_id="fetch_and_store_file",
        python_callable=fetch_and_store_file,
        op_kwargs={
            "ts_nodash": "{{ ts_nodash }}",
            "url": "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/hourly/air_temperature/historical/stundenwerte_TU_00433_19510101_20241231_hist.zip",
            "out_dir": "/Users/ashiqurrahman/DE_Projects/airflow29_home/dags/api_data_extraction/data",
            "txt_rows": 15,
            "use_curl": True
        },
    )

    fetch_store_simple
