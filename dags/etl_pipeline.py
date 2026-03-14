from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import os

from etl.parser import parse_log_file
from etl.dim_loader import (
    load_dim_time,
    load_dim_date,
    load_dim_resource,
    load_dim_browser,
    load_dim_client,
    load_dim_status,
    load_dim_os,
    load_dim_referrer,
)
from etl.fact_loader import load_fact_requests


CONN_ID = "warehouse_pg"
LOG_FOLDER = "/opt/airflow/iis_data"


def file_already_processed(file_name, conn_id):

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute(
        "SELECT 1 FROM processed_files WHERE file_name = %s;",
        (file_name,)
    )

    result = cursor.fetchone()

    cursor.close()
    conn.close()

    return result is not None


def mark_file_as_processed(file_name, conn_id):

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute(
        "INSERT INTO processed_files (file_name) VALUES (%s);",
        (file_name,)
    )

    conn.commit()
    cursor.close()
    conn.close()


def run_etl_for_new_files():

    print("Scanning log directory...")

    files = sorted([
        f for f in os.listdir(LOG_FOLDER)
        if f.endswith(".log")
    ])

    if not files:
        print("No log files found.")
        return

    processed_count = 0
    skipped_count = 0

    for file_name in files:

        file_path = os.path.join(LOG_FOLDER, file_name)

        if file_already_processed(file_name, CONN_ID):
            print(f"Skipping already processed file: {file_name}")
            skipped_count += 1
            continue

        print(f"Processing file: {file_name}")

        try:
            df = parse_log_file(file_path)

            if df.empty:
                print(f"No records found in {file_name}, skipping.")
                continue

            # Load dimensions
            df = load_dim_time(df, CONN_ID)
            df = load_dim_date(df, CONN_ID)
            df = load_dim_resource(df, CONN_ID)
            df = load_dim_browser(df, CONN_ID)
            df = load_dim_client(df, CONN_ID)
            df = load_dim_status(df, CONN_ID)
            df = load_dim_os(df, CONN_ID)
            df = load_dim_referrer(df, CONN_ID)

            # Load fact
            load_fact_requests(df, CONN_ID)

            # Mark as processed
            mark_file_as_processed(file_name, CONN_ID)

            processed_count += 1
            print(f"Finished processing: {file_name}")

        except Exception as e:
            print(f"Error processing {file_name}: {e}")
            continue

    print(f"ETL run complete. Processed: {processed_count} | Skipped: {skipped_count}")


with DAG(
    dag_id="iis_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
) as dag:

    etl_task = PythonOperator(
        task_id="process_new_log_files",
        python_callable=run_etl_for_new_files,
    )

    etl_task