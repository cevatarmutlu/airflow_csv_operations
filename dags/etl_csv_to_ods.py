from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from utils import write_csv_to_ods
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from utils.queries import create_queries

with DAG(
    dag_id="etl_csv_to_ods",
    schedule='@once',
    tags=['csv_to_ods']
):
    create_tables = SQLExecuteQueryOperator(
        task_id='create_tables',
        split_statements=True,
        conn_id='postgres',
        sql=create_queries
    )

    itemcategories = PythonOperator(
        task_id="itemcategories", 
        python_callable=write_csv_to_ods, 
        op_kwargs={
            'csv_path': '/data/itemcategories.csv', 
            'delimiter': ';', 
            'schema': 'ods',
            'table': 'itemcategories'
    })

    brands = PythonOperator(
        task_id="brands", 
        python_callable=write_csv_to_ods, 
        op_kwargs={
            'csv_path': '/data/brands.csv', 
            'delimiter': ';', 
            'schema': 'ods',
            'table': 'brands'
    })

    customers = PythonOperator(
        task_id="customers", 
        python_callable=write_csv_to_ods, 
        op_kwargs={
            'csv_path': '/data/customers.csv', 
            'delimiter': ';', 
            'schema': 'ods',
            'table': 'customers'
    })

    merchants = PythonOperator(
        task_id="merchants", 
        python_callable=write_csv_to_ods, 
        op_kwargs={
            'csv_path': '/data/merchants.csv', 
            'delimiter': ';', 
            'schema': 'ods',
            'table': 'merchants'
    })

    orders = PythonOperator(
        task_id="orders", 
        python_callable=write_csv_to_ods, 
        op_kwargs={
            'csv_path': '/data/orders.csv', 
            'delimiter': ';', 
            'schema': 'ods',
            'table': 'orders'
    })

    trigger_run_operator = TriggerDagRunOperator(
        task_id='trigger_ods_to_stg',
        trigger_dag_id='etl_ods_to_stg'
    )

    create_tables >> [itemcategories, brands, customers, merchants, orders] >> trigger_run_operator
