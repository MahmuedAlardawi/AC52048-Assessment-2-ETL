import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch


def clean(val):
    """Convert any NaN, pd.NA, or None to None, otherwise return as int."""
    try:
        if val is None or pd.isna(val):
            return None
        return int(val)
    except (TypeError, ValueError):
        return None


def load_fact_requests(df, conn_id):

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    insert_query = """
        INSERT INTO fact_requests (
            date_key,
            time_key,
            resource_key,
            status_key,
            browser_key,
            client_key,
            os_key,
            referrer_key,
            request_count,
            time_taken_ms
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """

    rows = []

    for _, row in df.iterrows():
        rows.append((
            clean(row.get("date_key")),
            clean(row.get("time_key")),
            clean(row.get("resource_key")),
            clean(row.get("status_key")),
            clean(row.get("browser_key")),
            clean(row.get("client_key")),
            clean(row.get("os_key")),
            clean(row.get("referrer_key")),
            1,
            clean(row.get("time-taken"))
        ))

    execute_batch(cursor, insert_query, rows)

    conn.commit()
    cursor.close()
    conn.close()