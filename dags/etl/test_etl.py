from parser import parse_log_file
from fact_loader import load_fact_requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from dim_loader import (
    load_dim_time,
    load_dim_date,
    load_dim_resource,
    load_dim_browser,
    load_dim_client,
    load_dim_status,
    load_dim_os,
    load_dim_referrer,
)

CONN_ID = "warehouse_pg"
FILE_PATH = "iis_data/u_ex091130.log"
FILE_NAME = "u_ex091130.log"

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


def run_full_etl():

    print("Starting ETL test...")

    if file_already_processed(FILE_NAME, CONN_ID):
        print(f"File '{FILE_NAME}' already processed. Skipping ETL.")
        return

    print("Parsing log file...")
    df = parse_log_file(FILE_PATH)
    print(f"Parsed log file. Rows: {len(df)}")

    df = load_dim_time(df, CONN_ID)
    df = load_dim_date(df, CONN_ID)
    df = load_dim_resource(df, CONN_ID)
    df = load_dim_browser(df, CONN_ID)
    df = load_dim_client(df, CONN_ID)
    df = load_dim_status(df, CONN_ID)
    df = load_dim_os(df, CONN_ID)
    df = load_dim_referrer(df, CONN_ID)

    print("Dimensions loaded.")

    load_fact_requests(df, CONN_ID)
    mark_file_as_processed(FILE_NAME, CONN_ID)

    print("Fact table loaded successfully.")
    print(f"File '{FILE_NAME}' marked as processed.")


if __name__ == "__main__":
    run_full_etl()