import os
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "warehouse_pg"
LOG_FOLDER = "/opt/airflow/iis_data"


def get_processed_files(conn_id):

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("SELECT file_name FROM processed_files;")

    processed = {row[0] for row in cursor.fetchall()}

    cursor.close()
    conn.close()

    return processed


def get_log_files():

    return {
        f for f in os.listdir(LOG_FOLDER)
        if f.endswith(".log")
    }


def check_unprocessed():

    print("Connecting to warehouse...")

    processed_files = get_processed_files(CONN_ID)
    log_files = get_log_files()

    unprocessed = sorted(log_files - processed_files)
    processed = sorted(log_files & processed_files)

    print(f"\nTotal log files found:  {len(log_files)}")
    print(f"Already processed:      {len(processed)}")
    print(f"Not yet processed:      {len(unprocessed)}")

    if unprocessed:
        print("\nUnprocessed files:")
        for f in unprocessed:
            print(f"  - {f}")
    else:
        print("\nAll files have been processed.")


if __name__ == "__main__":
    check_unprocessed()