from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from utils.queries import drop_queries, create_queries

with DAG(
    dag_id="drop_and_create_tables",
    schedule=None,
    tags=['drop_and_create_tables']
):
    drop_tables = SQLExecuteQueryOperator(
        task_id='drop_tables',
        conn_id='postgres',
        split_statements=True,
        sql=drop_queries
    )

    create_tables = SQLExecuteQueryOperator(
        task_id='create_tables',
        conn_id='postgres',
        split_statements=True,
        sql=create_queries
    )

    drop_tables >> create_tables