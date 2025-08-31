from __future__ import annotations
import pendulum
from pendulum import DateTime
import os
from airflow.decorators import dag, task
from scripts.etl_tasks import extract_sql_data, extract_csv_data, load_data_to_dw
from scripts.quality_tasks import run_quality_checks

default_args = {
    'owner': 'BanVicDataTeam',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': pendulum.duration(minutes=5),
}

@dag(
    dag_id='banvic_etl_pipeline',
    default_args=default_args,
    description='Pipeline ETL diário para o Data Warehouse do BanVic.',
    schedule_interval='35 4 * * *',
    start_date=pendulum.datetime(2025, 8, 30, tz="UTC"),
    catchup=False,
    tags=['banvic', 'etl', 'data-engineering-challenge'],
)
def banvic_etl_dag():
    @task
    def extract_sql(logical_date: DateTime) -> str:
        output_path = extract_sql_data(logical_date)
        return output_path

    @task
    def extract_csv(logical_date: DateTime) -> str:
        output_path = extract_csv_data(logical_date)
        return output_path

    @task
    def data_quality_gate(sql_output_path: str, csv_output_path: str) -> list[str]:
        execution_date_folder = os.path.basename(os.path.dirname(sql_output_path))
        run_quality_checks(execution_date_folder)
        return [sql_output_path, csv_output_path]

    @task
    def load_to_warehouse(staging_paths: list[str]):
        execution_date_folder = os.path.basename(os.path.dirname(staging_paths[0]))
        load_data_to_dw(execution_date_folder)

    sql_path = extract_sql()
    csv_path = extract_csv()
    
    quality_checked_paths = data_quality_gate(sql_output_path=sql_path, csv_output_path=csv_path)
    
    load_to_warehouse(staging_paths=quality_checked_paths)

banvic_etl_dag()