from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

with DAG(
    dag_id="warehouse_connection_test",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    test_query = PostgresOperator(
        task_id="test_select",
        postgres_conn_id="warehouse_pg",
        sql="SELECT 1;"
    )