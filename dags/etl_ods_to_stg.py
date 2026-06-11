from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from utils import data_transform
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

with DAG(
    dag_id="etl_ods_to_stg",
    schedule=None,
    tags=['ods_to_stg']
):
    item_category = PythonOperator(
        task_id="item_category", 
        python_callable=data_transform, 
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'item_category'
        }
    )
    
    buying_category = PythonOperator(
        task_id="buying_category", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'buying_category',
            'target_fields': ['buying_category_name']
        }
    )

    region = PythonOperator(
        task_id="region", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'region',
            'target_fields': ['region_name']
        }
    )


    merchant = PythonOperator(
        task_id="merchant",
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'merchant'
        }
    )


    brand = PythonOperator(
        task_id="brand",
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'brand',
            'target_fields': ['brand_name']
        }
    )


    customer = PythonOperator(
        task_id="customer", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'customer',
            'target_fields': ['customer_name']
        }
    )


    product = PythonOperator(
        task_id="product", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'product'
        }
    )

    order = PythonOperator(
        task_id="order", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'order'
        }
    )

    order_details = PythonOperator(
        task_id="order_details",
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'order_details',
            'target_fields': ['order_id', 'product_id', 'merchant_id', 'pcs', 'sales', 'return_sales', 'cancel_sales', 'calculated_sales', 'gross_sales', 'update_date']
        }
    )

    order_region = PythonOperator(
        task_id="order_region", 
        python_callable=data_transform,
        op_kwargs={
            'target_schema': 'stg', 
            'target_table': 'order_region',
            'target_fields': ['order_id', 'region_id']
        })
    
    trigger_run_operator = TriggerDagRunOperator(
        task_id='trigger_stg_to_dwh',
        trigger_dag_id='etl_stg_to_dwh'
    )
    
    (
        [item_category, buying_category, region, merchant, brand, customer] 
        >> product 
        >> order 
        >> [order_details, order_region] 
        >> trigger_run_operator
    )
