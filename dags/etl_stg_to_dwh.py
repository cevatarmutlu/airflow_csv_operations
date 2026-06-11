from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from utils import data_transform


with DAG(
    dag_id="etl_stg_to_dwh",
    schedule=None,
    tags=['stg_to_dwh']
):

    order = PythonOperator(
        task_id="order", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'dwh', 
            'target_table': 'order'
        }
    )

    order_details = PythonOperator(
        task_id="order_details",
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'dwh', 
            'target_table': 'order_details',
            'target_fields': ['order_id', 'product_id', 'brand_name', 'buying_category_name', 'merchant_name', 'item_category_name', 'pcs', 'sales', 'return_sales', 'cancel_sales', 'calculated_sales', 'gross_sales', 'update_date']
        }
    )

    order_region = PythonOperator(
        task_id="order_region", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'dwh', 
            'target_table': 'order_region',
            'target_fields': ['order_id', 'region_name']
        })
    
    order >> [order_details, order_region]
